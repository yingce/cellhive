package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
	"cellhive/internal/owner"
	"cellhive/internal/pitr"
	"cellhive/internal/replica"
	"cellhive/internal/upload"
)

type pitrPublisher struct {
	archive  *pitr.Archive
	replica  *replica.Manager
	owner    *owner.Manager
	store    *cellstore.Store
	capture  *cellcapture.Manager
	uploader *upload.Batcher
	node     string
	syncDO   func(context.Context, cell.Scope) error
}

func (p pitrPublisher) sync(ctx context.Context, sc cell.Scope) error {
	o, _, err := p.owner.Resolve(ctx, sc)
	if err != nil {
		return err
	}
	if err := p.authority(sc, o.Epoch).Verify(ctx, sc); err != nil {
		return err
	}
	if _, err := p.capture.Ensure(ctx, sc); err != nil {
		return err
	}
	c, release, err := p.store.AcquireResident(ctx, sc)
	if err != nil {
		return err
	}
	defer release()
	if c == nil {
		return owner.ErrNotOwner
	}
	ticket, err := c.CaptureTicket(ctx)
	if err != nil {
		return err
	}
	cut, err := p.capture.WaitTicket(ctx, sc, ticket)
	if err != nil {
		return err
	}
	if err := p.uploader.FlushScope(ctx, sc); err != nil {
		return err
	}
	if cut.Epoch != o.Epoch {
		return owner.ErrNotOwner
	}
	return p.publish(ctx, sc, o.Epoch, cut.TXID, true)
}

func (p pitrPublisher) authority(sc cell.Scope, epoch uint64) pitr.Authority {
	return pitr.Authority{Manager: p.owner, Scope: sc, Owner: cell.Owner{Node: p.node, Session: p.owner.Session, Epoch: epoch}}
}

func (p pitrPublisher) publish(ctx context.Context, sc cell.Scope, epoch, minimum uint64, manual bool) error {
	return p.archive.SyncReplica(ctx, p.replica, sc, p.authority(sc, epoch), minimum, manual)
}

func (p pitrPublisher) run(ctx context.Context, log *slog.Logger) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	type progress struct {
		epoch, uploaded uint64
		retryAt         time.Time
	}
	seen := make(map[cell.Scope]progress)
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			owned := make(map[cell.Scope]bool)
			for _, o := range p.owner.OwnedScopes() {
				isDO := o.Scope.Class != "__d1__"
				if !isDO && p.capture == nil {
					continue
				}
				if isDO {
					if _, _, err := cell.NativeDOIdentity(o.Scope); err != nil || p.syncDO == nil {
						continue
					}
				}
				owned[o.Scope] = true
				observed := progress{epoch: o.Epoch, uploaded: p.replica.L0Uploaded(o.Scope, o.Epoch), retryAt: now.Add(5 * time.Minute)}
				prev, ok := seen[o.Scope]
				if ok && observed.epoch == prev.epoch && observed.uploaded == prev.uploaded && (now.Before(prev.retryAt)) && !isDO {
					continue
				}
				job, cancel := context.WithTimeout(bucket.WithReadSource(ctx, bucket.MaintenanceRead), 30*time.Second)
				var err error
				if isDO {
					err = p.syncDO(job, o.Scope)
				} else {
					err = p.publish(job, o.Scope, o.Epoch, 0, false)
				}
				cancel()
				if err != nil && !errors.Is(err, pitr.ErrNotFound) && !errors.Is(err, owner.ErrNotOwner) {
					log.Warn("PITR archive deferred", "scope", o.Scope.String(), "epoch", o.Epoch, "err", err)
					observed.retryAt = now.Add(time.Minute)
				}
				seen[o.Scope] = observed
			}
			for sc := range seen {
				if !owned[sc] {
					delete(seen, sc)
				}
			}
		}
	}
}
