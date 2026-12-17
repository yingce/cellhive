package control

import (
	"errors"
	"testing"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
)

func TestCronBackfillGuardReopen(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	open := func() *Store {
		cs, err := cellstore.New(dir)
		if err != nil {
			t.Fatal(err)
		}
		return New(cs, nil)
	}
	s := open()
	sc := cell.Scope{Namespace: "gone", Class: cell.CronClass, ID: "timer"}
	if _, err := s.CreateApp(ctx, sc.Namespace, "ops"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteApp(ctx, sc.Namespace, "ops"); err != nil {
		t.Fatal(err)
	}
	jobs, err := s.PendingPurges(ctx, 1)
	if err != nil || len(jobs) != 1 {
		t.Fatal(jobs, err)
	}
	job, err := s.ClaimPurge(ctx, jobs[0], "purger")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.CompletePurge(ctx, job); err != nil {
		t.Fatal(err)
	}
	if _, err = s.BeginCronBackfill(ctx, sc, "wrong-job", "version"); err == nil {
		t.Fatal("accepted stale receipt")
	}
	g, err := s.BeginCronBackfill(ctx, sc, job.JobID, "version")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.cs.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	defer s.cs.Close()
	if got, err := s.PendingCronBackfill(ctx, sc); err != nil || got != g {
		t.Fatal(got, err)
	}
	if _, err = s.CreateApp(ctx, sc.Namespace, "other"); !errors.Is(err, ErrPurgeInProgress) {
		t.Fatal("guard lost on reopen", err)
	}
	other := sc
	other.ID = "other"
	if err = s.FinishCronBackfill(ctx, other, g); !errors.Is(err, ErrPurgeInProgress) {
		t.Fatal("cross-scope release", err)
	}
	if err = s.FinishCronBackfill(ctx, sc, g); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CreateApp(ctx, sc.Namespace, "other"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.BeginCronBackfill(ctx, sc, job.JobID, "version"); err == nil {
		t.Fatal("accepted reused namespace")
	}
}
