package server

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/control"
	"cellhive/internal/queue"
	"cellhive/internal/replica"
	"cellhive/internal/scheduleindex"
	"cellhive/internal/scheduleoutbox"
	"cellhive/internal/timer"
)

func TestNativeDLQReadDuplicateAckAndOutboxReceipt(t *testing.T) {
	s := newDomainServer(t)
	s.Replica = replica.New(s.Bucket)
	s.Store.NativeSchema = true
	s.Store.RecoverVerified = (cellcapture.ImageRecovery{Replica: s.Replica, Replay: func(context.Context, cell.Scope) error { return nil }, Verify: func(context.Context, cell.Scope) error { return nil }}).Recover
	s.Capture.NativeCuts = true
	s.Capture.Committer = s.CaptureCommitter()
	ctx := t.Context()
	if _, err := s.Control.CreateApp(ctx, "acme", "ops"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"jobs", "dlq"} {
		if _, err := s.Control.CreateResource(ctx, "acme", "queue", name, queue.Scope("acme", name).String(), "ops"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Control.Deploy(ctx, "acme", "worker", control.DeploySpec{BundleSHA: "sha", Consumers: []control.Consumer{{Queue: "jobs", DeadLetterQueue: "dlq"}}}, "ops"); err != nil {
		t.Fatal(err)
	}
	dlq := queue.Scope("acme", "dlq")
	claimSeededScope(t, s, dlq)
	var id string
	if err := s.capturedWrite(ctx, dlq, func() error {
		var err error
		id, err = s.Queue.Send(ctx, "acme", "dlq", []byte("dead letter"), "text", 0, "dedup")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.capturedWrite(ctx, dlq, func() error {
		got, err := s.Queue.Send(ctx, "acme", "dlq", []byte("dead letter"), "text", 0, "dedup")
		if got != id {
			t.Fatalf("dedup changed id %s -> %s", id, got)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	h := s.AdminHandler()
	rr := mustAdmin(t, h, http.MethodGet, "/v1/queue/dead-letters?namespace=acme&queue=jobs", "")
	var preview struct {
		Messages []queue.Message `json:"messages"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &preview); err != nil || len(preview.Messages) != 1 {
		t.Fatalf("native DLQ preview=%s err=%v", rr.Body.String(), err)
	}
	body, _ := json.Marshal(map[string]any{"message_ids": []string{id}})
	for i := 0; i < 2; i++ {
		mustAdmin(t, h, http.MethodPost, "/v1/queue/dead-letters/ack?namespace=acme&queue=jobs", string(body))
	}
	c, err := s.Store.Cell(ctx, dlq)
	if err != nil {
		t.Fatal(err)
	}
	var count int
	if err := c.DB.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE name IN ('cell_meta','_cf_cell_meta')`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("DLQ watermark rows=%d err=%v", count, err)
	}
	clock := cell.Scope{Namespace: "acme", Class: "__cron__", ID: "native-outbox"}
	if _, err := s.Owner.Claim(ctx, clock, time.Now()); err != nil {
		t.Fatal(err)
	}
	cc, err := s.Store.Cell(ctx, clock)
	if err != nil {
		t.Fatal(err)
	}
	clockStore, err := timer.NewStore(ctx, cc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Capture.Ensure(ctx, clock); err != nil {
		t.Fatal(err)
	}
	if err := clockStore.Upsert(ctx, timer.New(time.Now().Add(time.Hour).UnixMilli(), timer.KindCron, clock.String(), "job")); err != nil {
		t.Fatal(err)
	}
	published := 0
	publish := func(context.Context, scheduleindex.Hint) error { published++; return nil }
	if err := s.FlushScheduleOutbox(ctx, clock, false, publish); err != nil {
		t.Fatal(err)
	}
	snapshot, err := scheduleoutbox.Read(ctx, cc.DB, scheduleoutbox.Timer)
	if err != nil || snapshot.Pending {
		t.Fatalf("outbox receipt=%+v err=%v", snapshot, err)
	}
	if err := s.FlushScheduleOutbox(ctx, clock, true, publish); err != nil || published != 2 {
		t.Fatalf("no-op publication=%d err=%v", published, err)
	}
	if err := cc.DB.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE name IN ('cell_meta','_cf_cell_meta')`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("outbox watermark rows=%d err=%v", count, err)
	}
}
