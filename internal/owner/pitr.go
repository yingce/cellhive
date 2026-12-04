package owner

import (
	"context"
	"time"

	"cellhive/internal/cell"
)

// AuthorizePITR commits one archive projection with the same CAS token as
// owner transitions. prepare may finish an earlier committed projection and
// validate the new archive head's version before returning a new publication.
// A zero publication leaves the owner record unchanged.
func (m *Manager) AuthorizePITR(ctx context.Context, scope cell.Scope, expected cell.Owner, prepare func(cell.PITRPublication) (cell.PITRPublication, error)) error {
	cur, version, err := m.Resolve(ctx, scope)
	if err != nil {
		return err
	}
	if cur.Retired || cur.Node == "" || cur.Node != expected.Node || cur.Session != expected.Session || cur.Epoch != expected.Epoch {
		return ErrNotOwner
	}
	var publication cell.PITRPublication
	if prepare != nil {
		publication, err = prepare(cur.PITR)
		if err != nil {
			return err
		}
	}
	live, err := m.Live(ctx, cur, time.Now())
	if err != nil {
		return err
	}
	if !live {
		return ErrNotOwner
	}
	if publication.Archive == "" {
		return nil
	}
	cur.PITR = publication
	raw, err := cell.MarshalOwner(cur)
	if err != nil {
		return err
	}
	_, err = m.B.CAS(ctx, Key(scope), raw, version)
	return err
}
