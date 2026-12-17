package server

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/control"
	"cellhive/internal/nodelog"
	"cellhive/internal/owner"
)

type cronBackfillPlan struct {
	PendingOperation string `json:"pending_operation,omitempty"`
	Resolved         bool   `json:"resolved,omitempty"`
	Scope            string `json:"scope"`
	Epoch            uint64 `json:"epoch"`
	Node             string `json:"node"`
	Session          string `json:"session"`
	EmptyHistory     bool   `json:"empty_history,omitempty"`
	FirstTXID        uint64 `json:"first_txid"`
	PurgeJob         string `json:"purge_job"`
	Fingerprint      string `json:"fingerprint"`
	Applied          bool   `json:"applied"`
	RetiredEpoch     uint64 `json:"retired_epoch,omitempty"`
}

func (s *Server) handleCronBackfill(w http.ResponseWriter, r *http.Request) {
	p, ok := principalFrom(r.Context())
	if !ok || p.Kind != "admin" || !p.All {
		writeErr(w, 403, "platform_forbidden", "platform admin required")
		return
	}
	var req struct {
		Scope   string `json:"scope"`
		Apply   string `json:"apply"`
		Resolve string `json:"resolve"`
	}
	if !decodeControl(w, r, &req) {
		return
	}
	sc, err := cell.ParseScope(req.Scope)
	if err != nil || sc.Class != cell.CronClass {
		writeErr(w, 400, "bad_scope", "exact Cron scope required")
		return
	}
	if req.Apply != "" && req.Resolve != "" {
		writeErr(w, 400, "bad_request", "apply and resolve are mutually exclusive")
		return
	}
	plan, err := s.backfillCron(r.Context(), sc, req.Apply, req.Resolve)
	if err != nil {
		writeErr(w, 409, "cron_backfill_unconfirmed", err.Error())
		return
	}
	if plan.Resolved {
		s.Log.Info("Cron retirement guard resolved", "scope", plan.Scope, "operation", req.Resolve, "actor", p.Sub)
	}
	if plan.Applied {
		s.Log.Info("purged Cron retirement recorded", "scope", plan.Scope, "epoch", plan.Epoch, "purge", plan.PurgeJob, "actor", p.Sub)
	}
	writeJSON(w, 200, plan)
}

func (s *Server) backfillCron(ctx context.Context, sc cell.Scope, apply, resolve string) (cronBackfillPlan, error) {
	var plan cronBackfillPlan
	if s.Control == nil || s.Owner == nil || s.Replica == nil || s.NodeLog == nil || s.Lease == nil {
		return plan, errors.New("cron backfill requires full control and recovery authority")
	}
	var guard control.CronBackfillGuard
	if apply == "" {
		before, err := s.cleanupControlOwner(ctx, "")
		if err != nil {
			return plan, err
		}
		if before.Node != s.Owner.NodeID || before.Session != s.Owner.Session {
			return plan, owner.ErrNotOwner
		}
		guard, err = s.Control.PendingCronBackfill(ctx, sc)
		if err != nil {
			return plan, err
		}
		if resolve != "" {
			if guard.Operation != resolve {
				return plan, errors.New("Cron backfill operation changed; preview again")
			}
			if err = s.Replica.ResolveCronBackfill(ctx, sc, guard.Version, guard.Operation); err != nil {
				return plan, err
			}
			s.Owner.Invalidate(sc)
			if err = s.finishCronBackfill(ctx, sc, guard); err != nil {
				return plan, err
			}
			return cronBackfillPlan{Scope: sc.String(), Resolved: true}, nil
		}
		current, _, err := s.Owner.Resolve(ctx, sc)
		if err != nil && !errors.Is(err, owner.ErrUnowned) {
			return plan, err
		}
		if guard.Operation != "" || (current.RetirementJob == "cron-namespace-purge" && current.RetiredEpoch > 0) {
			return cronBackfillPlan{Scope: sc.String(), Epoch: current.Epoch, RetiredEpoch: current.RetiredEpoch, PendingOperation: guard.Operation}, nil
		}
	}
	err := s.Replica.BackfillCronRetirement(ctx, sc, apply != "", func(o cell.Owner, version string, first uint64) error {
		var rev, successor string
		if o.Node != "" {
			var rec nodelog.Record
			var err error
			rec, rev, err = s.NodeLog.Inspect(ctx, o.Node, o.Session)
			if err != nil {
				return err
			}
			if !fullyArchived(rec) && !(first == 0 && sealedWithoutProgress(rec)) {
				return errors.New("missing complete v3 archive proof")
			}
			l, err := s.Lease.Get(ctx, o.Node)
			if err != nil {
				return err
			}
			if l.Node != o.Node || !l.Live(time.Now()) || l.Session == "" || l.Session == o.Session {
				return errors.New("a live successor lease is required")
			}
			successor = l.Session
		}
		before, err := s.cleanupControlOwner(ctx, "")
		if err != nil {
			return err
		}
		if before.Node != s.Owner.NodeID || before.Session != s.Owner.Session {
			return owner.ErrNotOwner
		}
		job, err := s.Control.CronPurgeReceipt(ctx, sc.Namespace)
		if err != nil {
			return err
		}
		after, err := s.cleanupControlOwner(ctx, "")
		if err != nil {
			return err
		}
		if !sameCleanupControlOwner(before, after) {
			return owner.ErrNotOwner
		}
		plan = cronBackfillPlan{Scope: sc.String(), Epoch: o.Epoch, Node: o.Node, Session: o.Session, FirstTXID: first, EmptyHistory: first == 0, PurgeJob: job}
		fingerprint, err := json.Marshal([]any{plan, version, rev, before.Node, before.Session, before.Epoch, successor})
		if err != nil {
			return err
		}
		plan.Fingerprint = fmt.Sprintf("%x", sha256.Sum256(fingerprint))
		if apply == "" {
			return nil
		}
		if apply != plan.Fingerprint {
			return errors.New("preview changed; inspect the current plan")
		}
		// Install the fence only after fingerprint validation. Recheck the
		// receipt in the same transaction as the namespace exclusion.
		err = s.commitCronGuard(ctx, func() error {
			var e error
			guard, e = s.Control.BeginCronBackfill(ctx, sc, job, version)
			return e
		})
		if err != nil {
			return err
		}
		current, err := s.cleanupControlOwner(ctx, "")
		if err != nil {
			return err
		}
		if !sameCleanupControlOwner(before, current) {
			return owner.ErrNotOwner
		}
		return nil
	})
	plan.Applied = apply != "" && err == nil
	if err != nil {
		return cronBackfillPlan{}, err
	}
	if plan.Applied {
		plan.RetiredEpoch = plan.Epoch
		s.Owner.Invalidate(sc)
		if err := s.finishCronBackfill(ctx, sc, guard); err != nil {
			return cronBackfillPlan{}, err
		}
	}
	return plan, nil
}

// Ordinary single-node capture may confirm a local spool. Flush the control
// scope on both transitions so a cold takeover sees the same exclusion.
func (s *Server) commitCronGuard(ctx context.Context, write func() error) error {
	if err := s.reclamationCommit(ctx, write); err != nil {
		return err
	}
	if s.Uploader != nil {
		return s.Uploader.FlushScope(ctx, control.Scope())
	}
	return nil
}

func (s *Server) finishCronBackfill(ctx context.Context, sc cell.Scope, guard control.CronBackfillGuard) error {
	return s.commitCronGuard(ctx, func() error { return s.Control.FinishCronBackfill(ctx, sc, guard) })
}

func fullyArchived(r nodelog.Record) bool         { return validSealedCron(r, false) }
func sealedWithoutProgress(r nodelog.Record) bool { return validSealedCron(r, true) }
func validSealedCron(r nodelog.Record, empty bool) bool {
	count := len(r.Followers)
	if empty {
		count = 0
	}
	if r.Status != nodelog.StatusSealed || r.ProtoVersion != nodelog.ProtoVersionIdentity || r.RecoveryResolution != nil || len(r.Followers) == 0 || len(r.Followers) != len(r.FollowerRefs) || len(r.Progress) != count || len(r.CoveredSeq) != count {
		return false
	}
	seen := map[cell.PeerIdentity]bool{}
	for _, addr := range r.Followers {
		id := r.FollowerRefs[addr]
		if addr == "" || id.Node == "" || id.Instance == "" || seen[id] || !empty && (r.CoveredSeq[addr] == 0 || r.Progress[addr] != r.CoveredSeq[addr]) {
			return false
		}
		seen[id] = true
	}
	return true
}
