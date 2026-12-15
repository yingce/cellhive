package replica

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
)

// BackfillCronRetirement differs from purge-time retirement: it must never
// adopt a newer owner on conflict. The caller supplies the namespace and
// session proof after inventory and before a single version-bound CAS.
func (m *Manager) BackfillCronRetirement(ctx context.Context, sc cell.Scope, apply bool, verify func(cell.Owner, string, uint64) error) error {
	if sc.Class != cell.CronClass || verify == nil {
		return fmt.Errorf("replica: Cron scope and proof required")
	}
	if err := sc.Validate(); err != nil {
		return err
	}
	o, version, err := m.readResourceFenceOwner(ctx, sc)
	if err != nil {
		return err
	}
	missing := version == "" && o == (cell.Owner{})
	if !missing && (version == "" || o.Epoch == 0 || o.Role != cell.RoleCellAgent || o.Node == "" || o.Session == "" || o.Liveness != "node-lease" || o.Retired || o.RetiredEpoch != 0 || o.RetirementJob != "" || o.PITR != (cell.PITRPublication{})) {
		return fmt.Errorf("replica: expected original unfenced Cron owner")
	}
	latest, found, err := m.LatestEpoch(ctx, sc, 0)
	if err != nil {
		return err
	}
	if found && (missing || latest != o.Epoch) {
		return fmt.Errorf("replica: owner and latest epoch differ")
	}
	var first uint64
	if !found {
		n, err := m.emptyCronGeneration(ctx, sc, missing)
		if err != nil {
			return err
		}
		if missing {
			o.Epoch = n
			version = absentCronVersion + strconv.FormatUint(n, 10)
		} else if n != o.Epoch {
			return errors.New("replica: empty Cron generation mismatch")
		}
	} else {
		generation, _, err := m.resourceObjects().GetVersion(ctx, sc.Key()+"/owner-gen")
		if err == nil {
			n, err := strconv.ParseUint(strings.TrimSpace(string(generation)), 10, 64)
			if err != nil || n > o.Epoch {
				return fmt.Errorf("replica: incompatible Cron generation")
			}
		} else if !errors.Is(err, bucket.ErrNotFound) {
			return err
		}
		_, err = m.nativeRestorePlan(ctx, sc, 0)
		var gap *MissingPredecessor
		if err == nil {
			return fmt.Errorf("replica: no missing predecessor")
		}
		if !errors.As(err, &gap) {
			return err
		}
		first = gap.TXID
	}
	if err := verify(o, version, first); err != nil || !apply {
		return err
	}
	lock := m.resourceLock(sc)
	lock.Lock()
	defer lock.Unlock()
	if !found {
		n, err := m.emptyCronGeneration(ctx, sc, missing)
		if err != nil {
			return err
		}
		if n != o.Epoch {
			return errors.New("replica: Cron generation changed")
		}
	}
	released := cell.Owner{Epoch: o.Epoch, RetiredEpoch: o.Epoch, RetirementJob: "cron-namespace-purge"}
	raw, err := cell.MarshalOwner(released)
	if err != nil {
		return err
	}
	if missing {
		_, err = m.resourceObjects().ConditionalCreate(ctx, resourceFenceKey(sc), raw)
	} else {
		_, err = m.resourceObjects().CAS(ctx, resourceFenceKey(sc), raw, version)
	}
	if err != nil {
		return err
	}
	m.cacheFence(sc, resourceFence{JobID: released.RetirementJob, Epoch: o.Epoch, OwnerEpoch: o.Epoch}, "")
	return nil
}

const absentCronVersion = "absent-cron:"

// The absence of a restore plan alone is ambiguous. Reject any remaining
// object, even a malformed LTX key or metadata from a different incarnation.
func (m *Manager) emptyCronGeneration(ctx context.Context, sc cell.Scope, missing bool) (uint64, error) {
	obj := m.resourceObjects()
	key := sc.Key() + "/owner-gen"
	keys, next, err := obj.ListPage(ctx, sc.Key()+"/", "", 3)
	if err != nil {
		return 0, err
	}
	var hasOwner, hasGen bool
	for _, k := range keys {
		switch k.Key {
		case key:
			hasGen = true
		case resourceFenceKey(sc):
			hasOwner = true
		default:
			return 0, errors.New("replica: Cron history not empty")
		}
	}
	if next != "" || !hasGen || hasOwner == missing {
		return 0, errors.New("replica: incomplete empty Cron inventory")
	}
	data, _, err := obj.GetVersion(ctx, key)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || n == 0 || n == ^uint64(0) {
		return 0, errors.New("replica: invalid empty Cron generation")
	}
	return n, nil
}

// ResolveCronBackfill never repeats retirement. A read of the unchanged
// owner alone cannot exclude a delayed CAS from an interrupted request.
func (m *Manager) ResolveCronBackfill(ctx context.Context, sc cell.Scope, version, operation string) error {
	if sc.Class != cell.CronClass || version == "" || operation == "" {
		return errors.New("replica: invalid Cron backfill resolution")
	}
	lock := m.resourceLock(sc)
	lock.Lock()
	defer lock.Unlock()
	o, current, err := m.readResourceFenceOwner(ctx, sc)
	if err != nil {
		return err
	}
	if strings.HasPrefix(version, absentCronVersion) {
		if current != "" {
			return nil
		}
		n, err := strconv.ParseUint(strings.TrimPrefix(version, absentCronVersion), 10, 64)
		if err != nil || n == 0 {
			return errors.New("replica: malformed absent Cron guard")
		}
		raw, err := cell.MarshalOwner(cell.Owner{Epoch: n, CronBackfillCancel: operation})
		if err != nil {
			return err
		}
		_, err = m.resourceObjects().ConditionalCreate(ctx, resourceFenceKey(sc), raw)
		return err
	}
	if current == "" {
		return errors.New("replica: missing Cron owner during resolution")
	}
	if current != version {
		return nil
	}
	o.CronBackfillCancel = operation
	raw, err := cell.MarshalOwner(o)
	if err != nil {
		return err
	}
	next, err := m.resourceObjects().CAS(ctx, resourceFenceKey(sc), raw, version)
	if err != nil {
		return err
	}
	if next == "" || next == version {
		return errors.New("replica: Cron owner version unchanged")
	}
	return nil
}
