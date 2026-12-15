package control

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"

	"cellhive/internal/cell"
)

// CronPurgeReceipt accepts only the unambiguous legacy audit shape. A worker
// purge also emits purge.done, so require the hard-removed app row and the
// immediately preceding namespace deletion in the same SQLite snapshot.
func (s *Store) CronPurgeReceipt(ctx context.Context, ns string) (string, error) {
	if err := validateNS(ns); err != nil {
		return "", err
	}
	c, err := s.cell(ctx)
	if err != nil {
		return "", err
	}
	return cronPurgeReceipt(ctx, c.DB, ns)
}

func cronPurgeReceipt(ctx context.Context, q resourceQueryer, ns string) (string, error) {
	var job string
	err := q.QueryRowContext(ctx, `
 WITH recent AS (SELECT id,actor,action,target FROM audit WHERE ns=?1 ORDER BY id DESC LIMIT 2)
 SELECT target FROM recent
 WHERE id=(SELECT max(id) FROM recent) AND action='purge.done' AND actor='purge' AND target<>''
 AND EXISTS (SELECT 1 FROM recent WHERE id=(SELECT min(id) FROM recent) AND action='app.delete' AND target=?1)
 AND NOT EXISTS (SELECT 1 FROM apps WHERE ns=?1)
 AND NOT EXISTS (SELECT 1 FROM purges WHERE ns=?1)`, ns).Scan(&job)
	if errors.Is(err, sql.ErrNoRows) {
		return "", errors.New("control: missing completed namespace purge or namespace reused")
	}
	return job, err
}

// CronBackfillGuard uses the same namespace exclusion as CreateApp and deploy.
// A dedicated state keeps it out of the ordinary purge executor. For this
// state the job is the exact owner version and the holder is the Cron scope.
type CronBackfillGuard struct {
	Operation string
	Version   string
}

func (s *Store) BeginCronBackfill(ctx context.Context, sc cell.Scope, expectedJob, version string) (CronBackfillGuard, error) {
	if sc.Class != cell.CronClass || sc.Validate() != nil || version == "" || expectedJob == "" {
		return CronBackfillGuard{}, errors.New("control: invalid Cron backfill")
	}
	c, err := s.cell(ctx)
	if err != nil {
		return CronBackfillGuard{}, err
	}
	g := CronBackfillGuard{Operation: rand.Text(), Version: version}
	err = tx(ctx, c, func(t *sql.Tx) error {
		job, err := cronPurgeReceipt(ctx, t, sc.Namespace)
		if err != nil {
			return err
		}
		if job != expectedJob {
			return errors.New("control: namespace purge changed")
		}
		now := s.now().UnixMilli()
		_, err = t.ExecContext(ctx, `INSERT INTO purges(ns,worker,state,job_id,op_id,holder,requested_ms,updated_ms)
		 VALUES (?, '', 'cron-backfill', ?, ?, ?, ?, ?)`, sc.Namespace, version, g.Operation, sc.String(), now, now)
		return err
	})
	return g, err
}

func (s *Store) PendingCronBackfill(ctx context.Context, sc cell.Scope) (CronBackfillGuard, error) {
	c, err := s.cell(ctx)
	if err != nil {
		return CronBackfillGuard{}, err
	}
	var g CronBackfillGuard
	err = c.DB.QueryRowContext(ctx, `SELECT op_id,job_id FROM purges WHERE ns=? AND worker='' AND state='cron-backfill' AND holder=?`, sc.Namespace, sc.String()).Scan(&g.Operation, &g.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return CronBackfillGuard{}, nil
	}
	return g, err
}

func (s *Store) FinishCronBackfill(ctx context.Context, sc cell.Scope, g CronBackfillGuard) error {
	c, err := s.cell(ctx)
	if err != nil {
		return err
	}
	return tx(ctx, c, func(t *sql.Tx) error {
		res, err := t.ExecContext(ctx, `DELETE FROM purges WHERE ns=? AND worker='' AND state='cron-backfill'
		 AND holder=? AND op_id=? AND job_id=?`, sc.Namespace, sc.String(), g.Operation, g.Version)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrPurgeInProgress
		}
		return nil
	})
}
