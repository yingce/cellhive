package cellcapture

import (
	"context"
	"errors"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
)

func TestEnsureRebindsReopenedActivationAtSameEpoch(t *testing.T) {
	store, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sc := cell.Scope{Namespace: "n", Class: "__kv__", ID: "activation"}
	m := &Manager{Store: store, Committer: &recCommitter{}, AutoSnapshot: true, GroupCommitWait: time.Hour,
		Owner: func(context.Context, cell.Scope) (bool, uint64, error) { return true, 1, nil },
	}
	defer m.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := m.Ensure(ctx, sc); err != nil {
		t.Fatal(err)
	}
	old, _ := store.Cell(ctx, sc)
	oldTicket, err := old.CaptureTicket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Forget(ctx, sc); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Ensure(ctx, sc); err != nil {
		t.Fatal(err)
	}
	current, _ := store.Cell(ctx, sc)
	ticket, err := current.CaptureTicket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.WaitTicket(ctx, sc, ticket); err != nil {
		t.Fatalf("new activation reused old capture: %v", err)
	}
	if _, err := m.WaitTicket(ctx, sc, oldTicket); !errors.Is(err, cellstore.ErrInvalidCaptureTicket) {
		t.Fatalf("old activation ticket accepted: %v", err)
	}
}

func TestWaitTicketCannotUseUnverifiedInitializationWatermark(t *testing.T) {
	store, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sc := cell.Scope{Namespace: "n", Class: "__kv__", ID: "initializing"}
	c, err := store.Cell(t.Context(), sc)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := c.CaptureTicket(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	m := &Manager{Store: store, Committer: &recCommitter{}, AutoSnapshot: true,
		Owner: func(context.Context, cell.Scope) (bool, uint64, error) { return true, 1, nil },
		Durable: func(context.Context, cell.Scope, uint64) (uint64, error) {
			close(entered)
			<-release
			return 0, nil
		},
	}
	done := make(chan struct{})
	go func() { defer close(done); _, _ = m.Ensure(t.Context(), sc) }()
	defer func() { close(release); <-done; m.Stop() }()
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if position, err := m.WaitTicket(ctx, sc, ticket); !errors.Is(err, context.DeadlineExceeded) || position.TXID != 0 {
		t.Fatalf("initialization released unverified position=%+v err=%v", position, err)
	}
}
