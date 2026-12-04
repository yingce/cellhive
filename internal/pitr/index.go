package pitr

import (
	"context"
	"errors"
	"math/bits"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
)

// Entry i authenticates the point 2^i positions earlier. Sequence zero is
// reserved for legacy manifests. Sequence one can link into that legacy tail.
type pointLink struct {
	ID   string
	Time time.Time
}

func (m manifest) validateIndex() error {
	if m.Sequence == 0 && len(m.Ancestors) == 0 {
		return nil
	}
	if m.Sequence == 0 || len(m.Ancestors) != bits.Len64(m.Sequence-1) ||
		(len(m.Ancestors) > 0 && m.Ancestors[0].ID != m.Previous) {
		return errors.New("pitr: invalid ancestor index")
	}
	t := m.Time
	for _, link := range m.Ancestors {
		if !validDigest(link.ID) || link.Time.IsZero() || link.Time.After(t) {
			return errors.New("pitr: invalid ancestor reference")
		}
		t = link.Time
	}
	return nil
}

func (a *Archive) ancestor(ctx context.Context, dir string, m manifest, i int) (manifest, error) {
	link := m.Ancestors[i]
	prev, err := a.readManifest(ctx, dir, link.ID)
	if err == nil && (prev.Sequence != m.Sequence-(uint64(1)<<i) || !prev.Time.Equal(link.Time)) {
		err = errors.New("pitr: invalid ancestor sequence or time")
	}
	return prev, err
}

func (a *Archive) indexPoint(ctx context.Context, dir string, m *manifest, prev manifest) error {
	m.Sequence = prev.Sequence + 1
	if m.Sequence == 0 {
		return errors.New("pitr: point sequence exhausted")
	}
	if m.Sequence == 1 {
		return nil
	}
	m.Ancestors = append(m.Ancestors, pointLink{m.Previous, prev.Time})
	for i := 0; i < bits.Len64(m.Sequence-1)-1; i++ {
		m.Ancestors = append(m.Ancestors, prev.Ancestors[i])
		if i+1 < bits.Len64(m.Sequence-1)-1 {
			var err error
			prev, err = a.ancestor(ctx, dir, prev, i)
			if err != nil {
				return err
			}
		}
	}
	return m.validateIndex()
}

func (a *Archive) Resolve(ctx context.Context, scope cell.Scope, at time.Time) (Point, error) {
	dir, err := scopeDir(scope)
	if err != nil {
		return Point{}, err
	}
	h, _, err := a.readHead(ctx, dir)
	if err != nil {
		return Point{}, err
	}
	floor := a.now().Add(-Retention)
	if h.Latest == "" || at.Before(floor) {
		return Point{}, ErrNotFound
	}
	id := h.Latest
	m, err := a.readManifest(ctx, dir, id)
	for err == nil && !m.Time.Before(floor) && m.Time.After(at) {
		i := len(m.Ancestors) - 1
		for i >= 0 && !m.Ancestors[i].Time.After(at) {
			i--
		}
		if i >= 0 {
			id = m.Ancestors[i].ID
			m, err = a.ancestor(ctx, dir, m, i)
			continue
		}
		id = m.Previous
		if id == "" {
			return Point{}, ErrNotFound
		}
		m, err = a.readManifest(ctx, dir, id)
	}
	if err != nil {
		return Point{}, err
	}
	if m.Time.Before(floor) {
		return Point{}, ErrNotFound
	}
	return m.point(id), nil
}

func (a *Archive) lookup(ctx context.Context, scope cell.Scope, id string) (manifest, error) {
	dir, err := scopeDir(scope)
	if err != nil {
		return manifest{}, err
	}
	if !validDigest(id) {
		return manifest{}, ErrNotFound
	}
	h, _, err := a.readHead(ctx, dir)
	if err != nil {
		return manifest{}, err
	}
	if h.Latest == "" {
		return manifest{}, ErrNotFound
	}
	return a.lookupPublished(ctx, dir, h.Latest, id, a.now().Add(-Retention))
}

func (a *Archive) lookupPublished(ctx context.Context, dir, latest, id string, floor time.Time) (manifest, error) {
	target, err := a.readManifest(ctx, dir, id)
	if errors.Is(err, bucket.ErrNotFound) || err == nil && target.Time.Before(floor) {
		return manifest{}, ErrNotFound
	}
	if err != nil || latest == id {
		return target, err
	}
	current := latest
	m, err := a.readManifest(ctx, dir, current)
	for err == nil && m.Sequence > max(1, target.Sequence) {
		i := bits.Len64(m.Sequence-max(1, target.Sequence)) - 1
		current = m.Ancestors[i].ID
		m, err = a.ancestor(ctx, dir, m, i)
	}
	if err != nil {
		return manifest{}, err
	}
	if target.Sequence != 0 {
		if current != id {
			return manifest{}, ErrNotFound
		}
		return target, nil
	}
	// Legacy manifests had no sequence. Verify them against their original
	// authenticated Previous chain.
	for current != id {
		if m.Previous == "" || m.Time.Before(target.Time) {
			return manifest{}, ErrNotFound
		}
		current = m.Previous
		if current == id {
			break
		}
		m, err = a.readManifest(ctx, dir, current)
		if err != nil {
			return manifest{}, err
		}
	}
	return target, nil
}

func (a *Archive) Lookup(ctx context.Context, scope cell.Scope, id string) (Point, error) {
	m, err := a.lookup(ctx, scope, id)
	if err != nil {
		return Point{}, err
	}
	return m.point(id), nil
}

func (a *Archive) List(ctx context.Context, scope cell.Scope, before string, limit int) ([]Point, error) {
	if limit < 1 || limit > 100 {
		return nil, errors.New("pitr: limit outside 1..100")
	}
	dir, err := scopeDir(scope)
	if err != nil {
		return nil, err
	}
	h, _, err := a.readHead(ctx, dir)
	if err != nil {
		return nil, err
	}
	floor := a.now().Add(-Retention)
	id := h.Latest
	if before != "" {
		if id == "" || !validDigest(before) {
			return nil, ErrNotFound
		}
		m, err := a.lookupPublished(ctx, dir, id, before, floor)
		if err != nil {
			return nil, err
		}
		id = m.Previous
	}
	points := make([]Point, 0, limit)
	for id != "" && len(points) < limit {
		m, err := a.readManifest(ctx, dir, id)
		if err != nil {
			return nil, err
		}
		if m.Time.Before(floor) {
			break
		}
		points = append(points, m.point(id))
		id = m.Previous
	}
	return points, nil
}
