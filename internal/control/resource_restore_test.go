package control

import (
	"errors"
	"testing"
	"time"

	"cellhive/internal/cell"
)

func TestPITRRestoreDoesNotBlockUnrelatedResourceCreation(t *testing.T) {
	s := newStore(t, false)
	ctx := t.Context()
	src, err := s.CreateD1Resource(ctx, "tenant-a", "source", "review")
	if err != nil {
		t.Fatal(err)
	}
	started, unblock := make(chan struct{}), make(chan struct{})
	restoreDone := make(chan error, 1)
	go func() {
		_, err := s.CreateRestoredD1(ctx, "tenant-a", "copy", src.ID, "review", func(cell.Scope) error {
			close(started)
			<-unblock
			return nil
		})
		restoreDone <- err
	}()
	select {
	case <-started:
	case err := <-restoreDone:
		t.Fatalf("restore failed before install: %v", err)
	case <-time.After(time.Second):
		t.Fatal("no installer")
	}
	otherDone := make(chan error, 1)
	go func() {
		_, err := s.CreateD1Resource(ctx, "tenant-b", "unrelated", "review")
		otherDone <- err
	}()
	select {
	case err := <-otherDone:
		close(unblock)
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(unblock)
		<-restoreDone
		<-otherDone
		t.Fatal("unrelated create waited for restore upload")
	}
	if err := <-restoreDone; err != nil {
		t.Fatal(err)
	}
}

func TestPITRRestoreRevalidatesRegistrationAfterInstall(t *testing.T) {
	for _, change := range []string{"target", "source", "purge", "installer-failure"} {
		t.Run(change, func(t *testing.T) {
			s := newStore(t, false)
			ctx := t.Context()
			src, err := s.CreateD1Resource(ctx, "tenant", "source", "test")
			if err != nil {
				t.Fatal(err)
			}
			want := errors.New("install interrupted")
			var staged cell.Scope
			var concurrent Resource
			_, err = s.CreateRestoredD1(ctx, "tenant", "copy", src.ID, "test", func(target cell.Scope) error {
				staged = target
				switch change {
				case "target":
					want = ErrRestoreNameExists
					var err error
					concurrent, err = s.CreateD1Resource(ctx, "tenant", "copy", "test")
					return err
				case "source":
					want = ErrNotFound
					if err := s.DeleteD1Resource(ctx, "tenant", "source", src.ID, "test"); err != nil {
						return err
					}
					_, err := s.CreateD1Resource(ctx, "tenant", "source", "test")
					return err
				case "purge":
					want = ErrPurgeInProgress
					c, err := s.cell(ctx)
					if err != nil {
						return err
					}
					_, err = c.DB.ExecContext(ctx, `INSERT INTO purges(ns,worker,state,requested_ms,updated_ms) VALUES('tenant','','running',0,0)`)
					return err
				default:
					return want
				}
			})
			if !errors.Is(err, want) {
				t.Fatalf("restore error=%v want %v", err, want)
			}
			if staged.ID == "" {
				t.Fatal("installer did not run")
			}
			if got, err := s.D1ResourceByID(ctx, "tenant", staged.ID); !errors.Is(err, ErrNotFound) {
				t.Fatalf("staged target was published: %+v %v", got, err)
			}
			if change == "target" {
				got, err := s.ResolveResourceRef(ctx, "tenant", "d1", "copy", true)
				if err != nil || got != concurrent {
					t.Fatalf("concurrent target changed: %+v %v", got, err)
				}
			}
		})
	}
}
