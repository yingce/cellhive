package control

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestPurgeNotificationsProjectButReceivedNudgesDoNot(t *testing.T) {
	now := time.Now()
	calls := 0
	s := Store{now: func() time.Time { return now }, purgeWake: make(chan struct{}, 1), SchedulePurge: func(at time.Time) {
		calls++
		if !at.Equal(now) {
			t.Errorf("deadline=%v", at)
		}
	}}
	s.notifyPurge()
	if calls != 1 || len(s.purgeWake) != 1 {
		t.Fatal("mutation did not publish and wake")
	}
	<-s.purgeWake
	s.NudgePurge()
	if calls != 1 || len(s.purgeWake) != 1 {
		t.Fatal("received hint republished or failed to wake")
	}
}

func TestPurgeLoopProjectsIdleAndActiveDeadlines(t *testing.T) {
	for _, active := range []bool{false, true} {
		t.Run(map[bool]string{false: "idle", true: "active"}[active], func(t *testing.T) {
			s := newStore(t, false)
			now := time.Now()
			s.now = func() time.Time { return now }
			if active {
				if _, err := s.CreateApp(t.Context(), "demo", "test"); err != nil {
					t.Fatal(err)
				}
				if err := s.DeleteApp(t.Context(), "demo", "test"); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var next time.Time
			s.SchedulePurge = func(at time.Time) { next = at; cancel() }
			executor := &PurgeExecutor{Store: s, Holder: "test", Commit: func(_ context.Context, f func() error) error { return f() }, Hook: func(context.Context, string, string) (bool, error) { return false, nil }}
			s.RunPurgeLoop(ctx, nil, 5*time.Second, executor)
			delay := time.Minute
			if active {
				delay = 5 * time.Second
			}
			if !next.Equal(now.Add(delay)) {
				t.Fatalf("next=%v want=%v", next, now.Add(delay))
			}
		})
	}
}

func TestPurgeStandbyLogOnlyOnIdleProbe(t *testing.T) {
	remote := errors.New("remote owner")
	for _, tc := range []struct {
		name          string
		active, claim bool
		err           error
		debug         bool
	}{
		{"idle", false, false, remote, true},
		{"active", true, false, remote, false},
		{"claim", false, true, remote, false},
		{"lease", false, false, context.DeadlineExceeded, false},
		{"joined", false, false, errors.Join(remote, context.Canceled), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStore(t, false)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.claim {
				if _, err := s.CreateApp(ctx, "demo", "test"); err != nil {
					t.Fatal(err)
				}
				if err := s.DeleteApp(ctx, "demo", "test"); err != nil {
					t.Fatal(err)
				}
			}
			s.SchedulePurge = func(time.Time) { cancel() }
			calls := 0
			e := &PurgeExecutor{Store: s, Holder: "test", StandbyErr: remote,
				Commit: func(_ context.Context, f func() error) error {
					calls++
					if tc.claim && calls == 1 {
						return f()
					}
					return tc.err
				}, Hook: func(context.Context, string, string) (bool, error) { t.Fatal("unexpected purge"); return false, nil }}
			if tc.active {
				e.active = map[string]Purge{"job": {}}
			}
			var buf bytes.Buffer
			s.RunPurgeLoop(ctx, slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})), time.Second, e)
			want := "level=WARN msg=\"purge: retained\""
			if tc.debug {
				want = "level=DEBUG msg=\"purge: standby\""
			}
			if !strings.Contains(buf.String(), want) || (tc.debug && strings.Contains(buf.String(), "WARN")) || (tc.claim && calls < 2) {
				t.Fatalf("calls=%d log=%s", calls, buf.String())
			}
		})
	}
}
