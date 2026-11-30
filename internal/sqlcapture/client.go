package sqlcapture

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"cellhive/internal/bearertoken"
	"cellhive/internal/cell"
)

// HTTPCommitter submits captured LTX segments to a cell-agent owner and requires
// an actual RPO=0 durability proof: a fleet acknowledgement or a waited bucket
// commit. Async bucket acks (RPO>0) are rejected.
type HTTPCommitter struct {
	owner     string
	token     string
	followers []string
	client    *http.Client
	// RequireBucket waits for the authoritative object store before ack.
	// Local upload-spool fsync and fleet-only proofs are rejected. DO cold
	// restore reads bucket objects, so a fleet-only proof is insufficient.
	RequireBucket bool
	// RequireDOOwner keeps administrative whole-directory captures on bucket
	// proof when no claimed shard identity is attached to the gate context.
	RequireDOOwner bool
	captureMu      sync.Mutex
	captureEpochs  map[string]uint64
}

type doOwnerContextKey struct{}

type DOOwnerIdentity struct {
	Scope cell.Scope
	Node  string
	Epoch uint64
}

// WithDOOwner attaches the shard lease proven by the do-runtime router to one
// supervisor output gate. The cell-agent checks it before fleet confirmation.
func WithDOOwner(ctx context.Context, owner DOOwnerIdentity) context.Context {
	return context.WithValue(ctx, doOwnerContextKey{}, owner)
}

// DOOwner returns the activation identity attached by the supervisor.
func DOOwner(ctx context.Context) (DOOwnerIdentity, bool) {
	o, ok := ctx.Value(doOwnerContextKey{}).(DOOwnerIdentity)
	return o, ok && o.Epoch != 0
}

func NewHTTPCommitter(owner, token string, followers []string, client *http.Client) *HTTPCommitter {
	if client == nil {
		client = &http.Client{
			Transport: &http.Transport{MaxIdleConns: 128, MaxIdleConnsPerHost: 128},
			Timeout:   30 * time.Second,
		}
	}
	return &HTTPCommitter{
		owner: strings.TrimRight(owner, "/"), token: token,
		followers: append([]string(nil), followers...), client: client,
	}
}

func (c *HTTPCommitter) Claim(ctx context.Context, scope cell.Scope) error {
	body, _ := json.Marshal(map[string]string{"scope": scope.String()})
	status, response, err := c.post(ctx, "/v1/internal/claim", body)
	if err != nil {
		return err
	}
	if status != http.StatusOK && status != http.StatusConflict {
		return fmt.Errorf("sqlcapture: claim status %d: %s", status, response)
	}
	if c.RequireDOOwner {
		var result struct {
			Owner cell.Owner `json:"owner"`
		}
		if err := json.Unmarshal(response, &result); err != nil || result.Owner.Epoch == 0 {
			return fmt.Errorf("sqlcapture: claim did not return a capture owner")
		}
		c.setCaptureEpoch(scope, result.Owner.Epoch)
	}
	return nil
}

// AsyncCommitter is an optional Committer extension: CommitAsync writes the
// commit request and returns a channel resolved when the fleet proof completes.
// Concurrent calls may be in flight; the caller is responsible for ordering by
// delivering them in txid order. The channel must yield exactly one completion
// result (or close) after all work for that request has exited, including on
// cancellation. Capture shutdown joins outstanding results before closing Done.
type AsyncCommitter interface {
	CommitAsync(ctx context.Context, scope cell.Scope, epoch uint64, segment []byte, base uint64) <-chan error
}

var errCommitResponseUncertain = errors.New("sqlcapture: commit response uncertain")

// CommitAsync submits a pipelined commit and resolves the channel on ack. base
// is the first outstanding txid of this pipeline; the owner initializes the scope's
// ordering baseline from it on the first request.
func (c *HTTPCommitter) CommitAsync(ctx context.Context, scope cell.Scope, epoch uint64, segment []byte, base uint64) <-chan error {
	out := make(chan error, 1)
	go func() {
		err := c.commit(ctx, scope, epoch, segment, true, base)
		if ctx.Err() == nil && errors.Is(err, errCommitResponseUncertain) {
			err = c.commit(ctx, scope, epoch, segment, true, base)
		}
		out <- err
	}()
	return out
}

func (c *HTTPCommitter) Commit(ctx context.Context, scope cell.Scope, epoch uint64, segment []byte) error {
	return c.commit(ctx, scope, epoch, segment, false, 0)
}

func (c *HTTPCommitter) commit(ctx context.Context, scope cell.Scope, epoch uint64, segment []byte, pipelined bool, base uint64) error {
	return c.commitReader(ctx, scope, epoch, bytes.NewReader(segment), int64(len(segment)), pipelined, base, "")
}

func (c *HTTPCommitter) CommitSnapshotFile(ctx context.Context, scope cell.Scope, epoch, txid uint64, path string, size int64) error {
	return c.commitFile(ctx, scope, epoch, txid, path, size, "snapshot")
}
func (c *HTTPCommitter) CommitNativeFile(ctx context.Context, scope cell.Scope, epoch, txid uint64, path string, size int64) error {
	return c.commitFile(ctx, scope, epoch, txid, path, size, "native_file")
}
func (c *HTTPCommitter) commitFile(ctx context.Context, scope cell.Scope, epoch, txid uint64, path string, size int64, kind string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() != size {
		return fmt.Errorf("sqlcapture: snapshot spool size changed")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	return c.commitReader(ctx, scope, epoch, f, size, false, 0, kind)
}

func (c *HTTPCommitter) commitReader(ctx context.Context, scope cell.Scope, epoch uint64, body io.Reader, size int64, pipelined bool, base uint64, fileKind string) error {
	id, hasIdentity := DOOwner(ctx)
	if hasIdentity && epoch != id.Epoch {
		return fmt.Errorf("sqlcapture: data epoch differs from DO owner epoch")
	}
	if c.RequireDOOwner && !scope.IsReservedClass() && !hasIdentity {
		return fmt.Errorf("sqlcapture: native DO capture requires its owner identity")
	}
	path := fmt.Sprintf("/v1/internal/commit_binary?scope=%s&epoch=%d", url.QueryEscape(scope.String()), epoch)
	if pipelined {
		path += "&pipelined=1&base=" + strconv.FormatUint(base, 10)
	}
	if fileKind != "" {
		path += "&" + fileKind + "=1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.owner+path, body)
	if err != nil {
		return err
	}
	req.ContentLength = size
	req.Header.Set("content-type", "application/octet-stream")
	if err := bearertoken.SetInternal(req, c.token, "internal"); err != nil {
		return err
	}
	req.Header.Set("x-cellhive-followers", strings.Join(c.followers, ","))
	doOwner, hasDOOwner := ctx.Value(doOwnerContextKey{}).(DOOwnerIdentity)
	if hasDOOwner && doOwner.Epoch != 0 {
		captureEpoch, err := c.captureEpoch(ctx, scope)
		if err != nil {
			return err
		}
		req.Header.Set("x-cellhive-capture-owner-epoch", strconv.FormatUint(captureEpoch, 10))
		req.Header.Set("x-cellhive-do-owner-scope", doOwner.Scope.String())
		req.Header.Set("x-cellhive-do-owner-node", doOwner.Node)
		req.Header.Set("x-cellhive-do-owner-epoch", strconv.FormatUint(doOwner.Epoch, 10))
	}
	wantBucket := c.RequireBucket || (c.RequireDOOwner && (!hasDOOwner || doOwner.Epoch == 0))
	if wantBucket {
		req.Header.Set("x-cellhive-bucket-proof", "1")
	}
	client := c.client
	if fileKind != "" {
		copyClient := *client
		copyClient.Timeout = 0
		client = &copyClient
	}
	resp, err := client.Do(req)
	if err != nil {
		if pipelined {
			return errors.Join(errCommitResponseUncertain, err)
		}
		return err
	}
	defer resp.Body.Close()
	response, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		if pipelined {
			return errors.Join(errCommitResponseUncertain, err)
		}
		return err
	}
	status := resp.StatusCode
	if status != http.StatusOK {
		if status == http.StatusConflict {
			c.setCaptureEpoch(scope, 0)
		}
		err := fmt.Errorf("sqlcapture: commit status %d: %s", status, response)
		if pipelined && status >= 500 {
			return errors.Join(errCommitResponseUncertain, err)
		}
		return err
	}
	var result struct {
		Mode string `json:"mode"`
	}
	if err := json.Unmarshal(response, &result); err != nil {
		return fmt.Errorf("sqlcapture: decode commit response: %w", err)
	}
	if wantBucket {
		// Explicit bucket proof must see the object. Local spool fsync
		// (bucket-spool) and follower-only fleet acks are not enough.
		switch result.Mode {
		case "bucket", "bucket-batch":
			return nil
		case "bucket-spool", "fleet", "bucket-async":
			return fmt.Errorf("sqlcapture: durability not proven (mode %q is not an object-store proof)", result.Mode)
		default:
			return fmt.Errorf("sqlcapture: unexpected commit proof %q", result.Mode)
		}
	}
	switch result.Mode {
	case "fleet", "bucket", "bucket-batch", "bucket-spool":
		// fleet waits for a follower fsync. bucket and bucket-batch wait for the
		// object store. bucket-spool waits for the local upload spool; the object
		// follows in the batch. bucket-async can ack with nothing durable.
		return nil
	case "bucket-async":
		return fmt.Errorf("sqlcapture: durability not proven (mode %q uploads in background, RPO>0)", result.Mode)
	default:
		return fmt.Errorf("sqlcapture: unexpected commit proof %q", result.Mode)
	}
}

func (c *HTTPCommitter) post(ctx context.Context, path string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.owner+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("content-type", "application/json")
	if err := bearertoken.SetInternal(req, c.token, "internal"); err != nil {
		return 0, nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	response, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, response, err
}

func (c *HTTPCommitter) setCaptureEpoch(scope cell.Scope, epoch uint64) {
	c.captureMu.Lock()
	defer c.captureMu.Unlock()
	if c.captureEpochs == nil {
		c.captureEpochs = make(map[string]uint64)
	}
	if epoch == 0 {
		delete(c.captureEpochs, scope.String())
	} else {
		c.captureEpochs[scope.String()] = epoch
	}
}

func (c *HTTPCommitter) captureEpoch(ctx context.Context, scope cell.Scope) (uint64, error) {
	c.captureMu.Lock()
	epoch := c.captureEpochs[scope.String()]
	c.captureMu.Unlock()
	if epoch != 0 {
		return epoch, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.owner+"/v1/internal/resolve?scope="+url.QueryEscape(scope.String()), nil)
	if err != nil {
		return 0, err
	}
	if err := bearertoken.SetInternal(req, c.token, "internal"); err != nil {
		return 0, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("sqlcapture: resolve capture owner status %d", resp.StatusCode)
	}
	var result struct {
		Owned   bool       `json:"owned"`
		Expired bool       `json:"expired"`
		Owner   cell.Owner `json:"owner"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&result); err != nil {
		return 0, err
	}
	if !result.Owned || result.Expired || result.Owner.Epoch == 0 {
		if err := c.Claim(ctx, scope); err != nil {
			return 0, err
		}
		c.captureMu.Lock()
		epoch = c.captureEpochs[scope.String()]
		c.captureMu.Unlock()
		if epoch == 0 {
			return 0, fmt.Errorf("sqlcapture: capture owner unavailable")
		}
		return epoch, nil
	}
	c.setCaptureEpoch(scope, result.Owner.Epoch)
	return result.Owner.Epoch, nil
}
