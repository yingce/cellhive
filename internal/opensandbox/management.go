package opensandbox

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

const applicationLabel = "cellhive-application"
const namespaceLabel = "cellhive-namespace"

var managementID = regexp.MustCompile(`^[0-9a-f]{32}$`)

func namespaceID(ns string) string {
	hash := sha256.Sum256([]byte(ns))
	return hex.EncodeToString(hash[:16])
}

// ApplicationID identifies a DO application without exposing the storage ID.
func ApplicationID(namespace, worker, storageID, storageClass string) string {
	hash := sha256.Sum256([]byte(strings.Join([]string{namespace, worker, storageID, storageClass}, "\x00")))
	return hex.EncodeToString(hash[:16])
}

type SandboxPage struct {
	Items      []Sandbox `json:"items"`
	Pagination struct {
		HasNextPage bool `json:"hasNextPage"`
	} `json:"pagination"`
}

// ListManaged returns instances labelled by the CellHive DO host. Recheck
// metadata in the response before exposing a provider record to the caller.
func (c *Client) ListManaged(ctx context.Context, ns, app string, page, size int) (SandboxPage, error) {
	var result SandboxPage
	if ns == "" || (app != "" && !managementID.MatchString(app)) ||
		page < 1 || size < 1 || size > 200 {
		return result, errors.New("invalid managed sandbox query")
	}
	namespace := namespaceID(ns)
	metadata := namespaceLabel + "=" + namespace
	if app != "" {
		metadata += "&" + applicationLabel + "=" + app
	}
	query := url.Values{
		"metadata": {metadata},
		"page":     {strconv.Itoa(page)},
		"pageSize": {strconv.Itoa(size)},
	}
	if err := c.request(ctx, http.MethodGet, "/sandboxes?"+query.Encode(), nil, &result); err != nil {
		return SandboxPage{}, err
	}
	filtered := result.Items[:0]
	for _, item := range result.Items {
		if !identifier.MatchString(item.ID) || item.Metadata[namespaceLabel] != namespace ||
			!managementID.MatchString(item.Metadata[applicationLabel]) ||
			(app != "" && item.Metadata[applicationLabel] != app) {
			continue
		}
		filtered = append(filtered, item)
	}
	result.Items = filtered
	return result, nil
}

func (s Sandbox) Application() string { return s.Metadata[applicationLabel] }
