package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/control"
	"cellhive/internal/lease"
	"cellhive/internal/ltx"
	"cellhive/internal/nodelog"
	"cellhive/internal/owner"
	"cellhive/internal/replica"
	"cellhive/internal/upload"
)

func cronBackfillFixture(t *testing.T) (*Server, cell.Scope, func(string, int) cronBackfillPlan, cronBackfillPlan, []byte, []byte, string) {
	ctx := t.Context()
	s := newControlServer(t)
	s.Replica = replica.New(s.Bucket)
	s.Lease = lease.NewManager(s.Bucket, "previous", "current", "", "", time.Minute)
	s.Lease.Instance = "disk"
	if err := s.Lease.Publish(ctx, lease.Load{}); err != nil {
		t.Fatal(err)
	}
	s.NodeLog = nodelog.New(s.Bucket, "previous")
	addr := "http://peer"
	if _, err := s.NodeLog.OpenIdentified(ctx, "old", 1, map[string]cell.PeerIdentity{addr: {Node: "peer", Instance: "retained"}}); err != nil {
		t.Fatal(err)
	}
	sc := cell.Scope{Namespace: "gone", Class: cell.CronClass, ID: "schedule"}
	o := cell.Owner{Node: "previous", Role: cell.RoleCellAgent, Session: "old", Epoch: 10, Liveness: "node-lease"}
	raw, err := cell.MarshalOwner(o)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Bucket.Put(ctx, owner.Key(sc), raw); err != nil {
		t.Fatal(err)
	}
	seg, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: 512, Commit: 1, MinTXID: 62477, MaxTXID: 62477}, []ltx.WALPage{{PageNo: 1, Data: make([]byte, 512)}})
	if err != nil {
		t.Fatal(err)
	}
	key, _, err := s.Replica.Append(ctx, sc, 10, seg)
	if err != nil {
		t.Fatal(err)
	}
	admin := s.AdminHandler()
	const api = "/v1/control/gc/retired-cron"
	request := func(token string, status int) cronBackfillPlan {
		t.Helper()
		rr := adminDo(t, admin, "POST", api, "admin-tok", fmt.Sprintf(`{"scope":%q,"apply":%q}`, sc.String(), token))
		if rr.Code != status {
			t.Fatalf("got %d, want %d: %s", rr.Code, status, rr.Body.String())
		}
		var plan cronBackfillPlan
		if status == 200 {
			if err := json.Unmarshal(rr.Body.Bytes(), &plan); err != nil {
				t.Fatal(err)
			}
		}
		return plan
	}
	if _, err = s.Control.CreateApp(ctx, "gone", "test"); err != nil {
		t.Fatal(err)
	}
	if err = s.Control.DeleteApp(ctx, "gone", "test"); err != nil {
		t.Fatal(err)
	}
	jobs, err := s.Control.PendingPurges(ctx, 1)
	if err != nil || len(jobs) != 1 {
		t.Fatal(jobs, err)
	}
	j, err := s.Control.ClaimPurge(ctx, jobs[0], "holder")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Control.CompletePurge(ctx, j); err != nil {
		t.Fatal(err)
	}
	request("", 409) // open session
	if _, err = s.NodeLog.SetStatus(ctx, o.Node, o.Session, nodelog.StatusRecovering); err != nil {
		t.Fatal(err)
	}
	if err = s.NodeLog.Checkpoint(ctx, o.Node, o.Session, addr, 352179); err != nil {
		t.Fatal(err)
	}
	if _, err = s.NodeLog.SealCovered(ctx, o.Node, o.Session, map[string]uint64{addr: 352179}); err != nil {
		t.Fatal(err)
	}
	plan := request("", 200)
	if plan.Applied || plan.Epoch != 10 || plan.FirstTXID != 62477 || plan.PurgeJob != j.JobID || len(plan.Fingerprint) != 64 {
		t.Fatal(plan)
	}
	return s, sc, request, plan, raw, seg, key
}

func TestCronBackfillRequiresExactProof(t *testing.T) {
	ctx := t.Context()
	s, sc, request, plan, raw, seg, key := cronBackfillFixture(t)
	o, err := cell.UnmarshalOwner(raw)
	if err != nil {
		t.Fatal(err)
	}
	request("wrong", 409)
	if got, _, err := s.Bucket.Get(ctx, owner.Key(sc)); err != nil || !bytes.Equal(got, raw) {
		t.Fatal("preview or failed request modified owner", err)
	}
	if _, err := s.Replica.VerifyFollowerSegments(ctx, sc, 10, [][]byte{seg}); err == nil {
		t.Fatal("missing predecessor accepted without proof")
	}
	original := s.Replica.B
	intercepted := false
	s.Replica.B = &cronCASProbe{Bucket: original, key: owner.Key(sc), before: func() {
		intercepted = true
		if _, e := s.Control.CreateApp(ctx, sc.Namespace, "concurrent"); !errors.Is(e, control.ErrPurgeInProgress) {
			t.Fatalf("namespace recreation during retirement: %v", e)
		}
	}}
	if !request(plan.Fingerprint, 200).Applied {
		t.Fatal("not applied")
	}
	s.Replica.B = original
	if !intercepted {
		t.Fatal("missing owner CAS")
	}
	request(plan.Fingerprint, 409)
	if status := request("", 200); status.Applied || status.RetiredEpoch != 10 || status.Fingerprint != "" {
		t.Fatalf("confirmation read: %+v", status)
	}
	if matched, err := s.Replica.VerifyFollowerSegments(ctx, sc, 10, [][]byte{seg}); err != nil || len(matched) != 1 || matched[0] != 1 {
		t.Fatal(matched, err)
	}
	if _, _, err := s.Replica.Append(ctx, sc, 10, seg); !errors.Is(err, replica.ErrResourceDeleted) {
		t.Fatal("late replay", err)
	}
	if got, _, err := s.Bucket.Get(ctx, key); err != nil || !bytes.Equal(got, seg) {
		t.Fatal("changed source", err)
	}
	if retired, err := s.Replica.EpochRetired(ctx, sc, 11); err != nil || retired {
		t.Fatal(retired, err)
	}
	// A racing successor changes the owner CAS version. No retry may adopt it.
	if _, err = s.Bucket.Put(ctx, owner.Key(sc), raw); err != nil {
		t.Fatal(err)
	}
	err = s.Replica.BackfillCronRetirement(ctx, sc, true, func(cell.Owner, string, uint64) error {
		o.Epoch = 11
		next, _ := cell.MarshalOwner(o)
		_, err := s.Bucket.Put(ctx, owner.Key(sc), next)
		return err
	})
	if !errors.Is(err, bucket.ErrPrecondition) {
		t.Fatalf("owner CAS race: %v", err)
	}
	if _, err = s.Bucket.Put(ctx, owner.Key(sc), raw); err != nil {
		t.Fatal(err)
	}
	again := request("", 200)
	if _, err = s.Control.CreateApp(ctx, "gone", "test"); err != nil {
		t.Fatal(err)
	}
	request(again.Fingerprint, 409)
}

type cronCASProbe struct {
	bucket.Bucket
	key         string
	before      func()
	interrupted bool
	committed   bool
	late        func() error
}

func (b *cronCASProbe) CAS(ctx context.Context, key string, data []byte, etag string) (string, error) {
	if key == b.key {
		if b.before != nil {
			b.before()
		}
		if b.interrupted {
			b.late = func() error { _, err := b.Bucket.CAS(ctx, key, data, etag); return err }
			if b.committed {
				if err := b.late(); err != nil {
					return "", err
				}
			}
			return "", context.DeadlineExceeded
		}
	}
	return b.Bucket.CAS(ctx, key, data, etag)
}

func TestCronBackfillInterrupted(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed=%t", committed), func(t *testing.T) {
			ctx := t.Context()
			s, sc, request, plan, _, _, _ := cronBackfillFixture(t)
			probe := &cronCASProbe{Bucket: s.Replica.B, key: owner.Key(sc), interrupted: true, committed: committed}
			s.Replica.B = probe
			request(plan.Fingerprint, 409)
			if probe.late == nil {
				t.Fatal("owner CAS not attempted")
			}
			s.Replica = replica.New(s.Bucket)
			pending := request("", 200)
			if pending.PendingOperation == "" || pending.Fingerprint != "" || (pending.RetiredEpoch > 0) != committed {
				t.Fatalf("unknown result: %+v", pending)
			}
			request(plan.Fingerprint, 409)
			if _, err := s.Control.CreateApp(ctx, sc.Namespace, "other"); !errors.Is(err, control.ErrPurgeInProgress) {
				t.Fatal("lost exclusion", err)
			}
			if _, err := s.Control.CreateApp(ctx, "unrelated", "other"); err != nil {
				t.Fatal(err)
			}
			if jobs, err := s.Control.PendingPurges(ctx, 10); err != nil || len(jobs) != 0 {
				t.Fatal(jobs, err)
			}
			resolve := func(op string) int {
				return adminDo(t, s.AdminHandler(), "POST", "/v1/control/gc/retired-cron", "admin-tok", fmt.Sprintf(`{"scope":%q,"resolve":%q}`, sc.String(), op)).Code
			}
			if resolve("stale") != 409 || resolve(pending.PendingOperation) != 200 || resolve(pending.PendingOperation) != 409 {
				t.Fatal("incorrect resolution")
			}
			status := request("", 200)
			if status.PendingOperation != "" || (status.RetiredEpoch > 0) != committed || (!committed && (status.Fingerprint == plan.Fingerprint || status.Fingerprint == "")) {
				t.Fatal(status)
			}
			if _, err := s.Control.CreateApp(ctx, sc.Namespace, "other"); err != nil {
				t.Fatal(err)
			}
			if err := probe.late(); !errors.Is(err, bucket.ErrPrecondition) {
				t.Fatalf("late CAS: %v", err)
			}
		})
	}
}

type cancelCronUpload struct{ cancel context.CancelFunc }

func (b cancelCronUpload) AppendBatch(context.Context, cell.Scope, uint64, [][]byte) (string, string, error) {
	b.cancel()
	return "", "", context.Canceled
}

func TestCronBackfillRequiresControlUpload(t *testing.T) {
	s, sc, request, plan, raw, _, _ := cronBackfillFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	up := upload.New(cancelCronUpload{cancel}, s.Log, 256, 1<<20, time.Hour)
	spool, err := upload.OpenSpool(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	up.SetSpool(spool)
	up.Start(ctx)
	defer func() { cancel(); up.Stop() }()
	s.Uploader = up
	if err = up.EnqueueSpool(ctx, control.Scope(), 1, nativeTestFile(t, 1, 1, []byte("guard"))); err != nil {
		t.Fatal(err)
	}
	if _, err = s.backfillCron(ctx, sc, plan.Fingerprint, ""); err == nil || ctx.Err() == nil {
		t.Fatal("did not wait for control upload", err)
	}
	if got, _, err := s.Bucket.Get(t.Context(), owner.Key(sc)); err != nil || !bytes.Equal(got, raw) {
		t.Fatal("owner changed before control upload", err)
	}
	if request("", 200).PendingOperation == "" {
		t.Fatal("lost guard after failed upload")
	}
}

func TestCronBackfillEmptyHistory(t *testing.T) {
	for _, missing := range []bool{true, false} {
		t.Run(fmt.Sprint(missing), func(t *testing.T) {
			ctx := t.Context()
			s, sc, request, gap, _, seg, key := cronBackfillFixture(t)
			if err := s.Bucket.Delete(ctx, key); err != nil {
				t.Fatal(err)
			}
			if missing {
				if err := s.Bucket.Delete(ctx, owner.Key(sc)); err != nil {
					t.Fatal(err)
				}
			}
			request("", 409)
			gen := sc.Key() + "/owner-gen"
			if _, err := s.Bucket.Put(ctx, gen, []byte("10")); err != nil {
				t.Fatal(err)
			}
			if !missing {
				rec, _, err := s.NodeLog.Inspect(ctx, "previous", "old")
				if err != nil {
					t.Fatal(err)
				}
				rec.CoveredSeq = nil
				save := func() {
					b, _ := json.Marshal(rec)
					if _, err := s.Bucket.Put(ctx, nodelog.Key("previous", "old"), b); err != nil {
						t.Fatal(err)
					}
				}
				save()
				request("", 409)
				rec.Progress = nil
				save()
			}
			plan := request("", 200)
			if !plan.EmptyHistory || plan.Epoch != 10 || plan.FirstTXID != 0 || plan.Fingerprint == gap.Fingerprint {
				t.Fatal(plan)
			}
			request(gap.Fingerprint, 409)
			if _, err := s.Bucket.Put(ctx, gen, []byte("11")); err != nil {
				t.Fatal(err)
			}
			request(plan.Fingerprint, 409)
			if _, err := s.Bucket.Put(ctx, gen, []byte("10")); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Bucket.Put(ctx, sc.Key()+"/unexpected", []byte("x")); err != nil {
				t.Fatal(err)
			}
			request("", 409)
			if err := s.Bucket.Delete(ctx, sc.Key()+"/unexpected"); err != nil {
				t.Fatal(err)
			}
			plan = request("", 200)
			if !request(plan.Fingerprint, 200).Applied || request("", 200).RetiredEpoch != 10 {
				t.Fatal("not retired")
			}
			if matched, err := s.Replica.VerifyFollowerSegments(ctx, sc, 10, [][]byte{seg}); err != nil || matched[0] != 1 {
				t.Fatal(matched, err)
			}
			if retired, err := s.Replica.EpochRetired(ctx, sc, 11); err != nil || retired {
				t.Fatal(retired, err)
			}
		})
	}
}

func TestCronBackfillAbsentCancellation(t *testing.T) {
	s, sc, _, _, _, _, key := cronBackfillFixture(t)
	ctx := t.Context()
	for _, k := range []string{key, owner.Key(sc)} {
		if err := s.Bucket.Delete(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Bucket.Put(ctx, sc.Key()+"/owner-gen", []byte("10")); err != nil {
		t.Fatal(err)
	}
	var version string
	if err := s.Replica.BackfillCronRetirement(ctx, sc, false, func(_ cell.Owner, v string, _ uint64) error { version = v; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := s.Replica.ResolveCronBackfill(ctx, sc, version, "op"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Bucket.ConditionalCreate(ctx, owner.Key(sc), []byte("late")); !errors.Is(err, bucket.ErrPrecondition) {
		t.Fatal(err)
	}
	o, _, err := s.Owner.Resolve(ctx, sc)
	if err != nil || o.Epoch != 10 || o.RetiredEpoch != 0 {
		t.Fatal(o, err)
	}
}
