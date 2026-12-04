package pitr

import (
	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"cellhive/internal/replica"
	"context"
	"errors"
	"time"
)

// SyncReplica advances the archive through provable native bucket cuts.
func (a *Archive) SyncReplica(ctx context.Context, rep *replica.Manager, sc cell.Scope, authority Authority, minimum uint64, manual bool) error {
	if err := authority.validate(sc); err != nil {
		return err
	}
	if !manual {
		enabled, err := a.Enabled(ctx, sc)
		if err != nil {
			return err
		}
		if !enabled {
			return ErrNotFound
		}
	}
	if err := a.replay(ctx, authority); err != nil {
		return err
	}
	point, writer, err := a.Cursor(ctx, sc)
	if err != nil && !(errors.Is(err, ErrNotFound) && manual) {
		return err
	}
	current := authority.writer()
	if writer.Epoch > current.Epoch || writer.Epoch == current.Epoch && writer != current {
		return ErrConflict
	}
	if manual && minimum != 0 && writer == current && point.TXID >= minimum && point.Time.After(time.Now().Add(-Retention)) {
		return nil
	}
	last := point.TXID
	err = rep.VisitPITRCuts(ctx, sc, current.Epoch, last, func(raws [][]byte, cut uint64) error {
		h, err := ltx.ParseNativeHeader(raws[len(raws)-1])
		if err != nil {
			return err
		}
		at := time.UnixMilli(h.Timestamp)
		if h.Timestamp <= 0 || last == 0 && at.Before(time.Now().Add(-Retention)) {
			at = point.Time
			if at.IsZero() {
				at = time.Now()
			}
		}
		now := time.Now()
		if at.After(now) || at.Before(point.Time) || (manual && cut == last && point.Time.Before(now.Add(-Retention))) {
			at = now
		}
		inputs := raws
		if last != 0 && writer == current && cut > last {
			inputs = raws[len(raws)-1:]
		}
		next, err := a.publishCut(ctx, sc, authority, inputs, at)
		if err != nil {
			return err
		}
		point, writer, last = next, current, next.TXID
		return nil
	})
	if err != nil {
		return err
	}
	if point.TXID < minimum {
		return errors.New("pitr: captured target has not reached the archive")
	}
	return nil
}
