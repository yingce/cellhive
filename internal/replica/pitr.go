package replica

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"sort"

	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"cellhive/internal/restore"
)

// VisitPITRCuts reads a fixed inventory of one canonical lineage. A confirmed
// checkpoint supplies the baseline. After that checkpoint only L0 batch ends
// can advance the archive; promotions must never hide intermediate cuts.
func (m *Manager) VisitPITRCuts(ctx context.Context, scope cell.Scope, epoch, last uint64, visit func([][]byte, uint64) error) error {
	source, err := m.pitrSourceFiles(ctx, scope, epoch, last)
	if err != nil {
		return err
	}
	files := source.files
	var end uint64
	for _, f := range files {
		if f.epoch == epoch {
			end = max(end, f.max)
		}
	}
	if end == 0 || end < last {
		return fmt.Errorf("pitr: current data epoch %d cannot prove published cut %d", epoch, last)
	}
	if last == 0 {
		last = end
	}
	var l0 []epochFile
	for _, f := range files {
		if f.level == 0 && (f.min > 1 || source.detached[f.key]) && f.max > last {
			l0 = append(l0, f)
		}
	}
	prefix := make([]epochFile, 0, len(files))
	var base epochFile
	for _, f := range files {
		if f.max > last {
			continue
		}
		if f.min != 1 {
			prefix = append(prefix, f)
		} else if f.max > base.max || f.max == base.max && f.epoch > base.epoch {
			base = f
		}
	}
	if base.min == 0 {
		return fmt.Errorf("pitr: missing baseline at %d", last)
	}
	// A complete native baseline may also be stored at L0 or L2.
	base.level = 9
	prefix = append(prefix, base)
	plan, err := planEpochFiles(prefix)
	if err != nil {
		return err
	}
	if len(plan) == 0 || plan[len(plan)-1].max != last {
		return fmt.Errorf("pitr: missing exact source proof at %d", last)
	}
	segments, err := m.readNativePlan(ctx, plan)
	if err != nil {
		return err
	}
	raws := make([][]byte, 0, len(segments)+len(l0))
	for _, seg := range segments {
		raws = append(raws, seg.Raw)
	}
	if last == end {
		return visit(raws, last)
	}
	sort.Slice(l0, func(i, j int) bool {
		if l0[i].max != l0[j].max {
			return l0[i].max < l0[j].max
		}
		return l0[i].min > l0[j].min
	})
	cuts := make([]uint64, 0, len(l0))
	prefixCount := len(raws)
	for _, f := range l0 {
		if f.max <= last {
			continue
		}
		if source.detached[f.key] {
			if f.max != last+1 {
				return fmt.Errorf("pitr: detached baseline at %d cannot follow %d", f.max, last)
			}
		} else if f.min != last+1 {
			return fmt.Errorf("pitr: incomplete or overlapping L0 after %d: %d-%d", last, f.min, f.max)
		}
		seg, err := m.readNativePlan(ctx, []epochFile{f})
		if err != nil {
			return err
		}
		raw := seg[0].Raw
		if source.detached[f.key] {
			raw, err = pitrDetachedContinuation(ctx, raws, raw)
			if err != nil {
				return err
			}
		}
		raws = append(raws, raw)
		if proof, ok := source.folded[f.epoch]; ok && f.max == proof.max {
			snapshot, err := m.readNativePlan(ctx, []epochFile{proof})
			if err != nil {
				return err
			}
			if err := pitrCheckFoldedImage(ctx, raws, snapshot[0].Raw); err != nil {
				return fmt.Errorf("pitr: epoch %d Fold proof: %w", f.epoch, err)
			}
			delete(source.folded, f.epoch)
		}
		cuts = append(cuts, f.max)
		last = f.max
	}
	if last != end {
		return fmt.Errorf("pitr: missing L0 through %d (have %d)", end, last)
	}
	if len(source.folded) != 0 {
		return fmt.Errorf("pitr: missing L0 cut for Fold proof")
	}
	// Prove all epoch boundaries before publishing any older tail.
	for i, cut := range cuts {
		if err := visit(raws[:prefixCount+i+1], cut); err != nil {
			return err
		}
	}
	return nil
}

func pitrDetachedContinuation(ctx context.Context, predecessor [][]byte, snapshot []byte) ([]byte, error) {
	prev, err := restore.IndexChain(predecessor)
	if err != nil {
		return nil, err
	}
	next, err := restore.IndexChain([][]byte{snapshot})
	if err != nil {
		return nil, err
	}
	if next.Watermark != prev.Watermark+1 || next.Commit != prev.Commit || next.PageSize != prev.PageSize {
		return nil, fmt.Errorf("pitr: detached baseline shape or watermark disagrees with its predecessor")
	}
	if err := pitrCompareImages(ctx, prev, next); err != nil {
		return nil, err
	}
	h, err := ltx.ParseNativeHeader(snapshot)
	if err != nil {
		return nil, err
	}
	// The detached snapshot proved the exact same image. Encode only the
	// watermark transition in the PITR lineage, leaving the online LTX intact.
	return ltx.EncodeNativePages(ltx.NativeHeader{
		PageSize: next.PageSize, Commit: next.Commit, MinTXID: next.Watermark, MaxTXID: next.Watermark, Timestamp: h.Timestamp,
	}, nil)
}

func pitrCheckFoldedImage(ctx context.Context, raws [][]byte, snapshot []byte) error {
	prev, err := restore.IndexChain(raws)
	if err != nil {
		return err
	}
	next, err := restore.IndexChain([][]byte{snapshot})
	if err != nil {
		return err
	}
	if next.Watermark != prev.Watermark || next.Commit != prev.Commit || next.PageSize != prev.PageSize {
		return fmt.Errorf("pitr: Fold baseline shape or watermark differs")
	}
	return pitrCompareImages(ctx, prev, next)
}

func pitrCompareImages(ctx context.Context, prev, next *restore.PageIndex) error {
	lockPage := uint64(0x40000000)/uint64(next.PageSize) + 1
	for page := uint64(1); page <= uint64(next.Commit); page++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if page == lockPage {
			continue
		}
		before, err := prev.Page(uint32(page))
		if err != nil {
			return err
		}
		after, err := next.Page(uint32(page))
		if err != nil {
			return err
		}
		if !bytes.Equal(before, after) {
			return fmt.Errorf("pitr: baseline at %d differs from reconstructed image on page %d", next.Watermark, page)
		}
	}
	return nil
}

type pitrInventory struct {
	files    []epochFile
	detached map[string]bool
	folded   map[uint64]epochFile
}

// pitrSourceFiles keeps earlier L0 ends visible even after Fold publishes a
// newer complete snapshot. Only the actual continuation may reopen the
// predecessor history of a snapshot epoch.
func (m *Manager) pitrSourceFiles(ctx context.Context, scope cell.Scope, epoch, last uint64) (pitrInventory, error) {
	if last == 0 {
		files, err := m.epochChain(ctx, scope, epoch)
		return pitrInventory{files: files}, err
	}
	epochs, err := m.epochDirs(ctx, scope, epoch)
	if err != nil {
		return pitrInventory{}, err
	}
	fence, _, err := m.readResourceFence(ctx, scope)
	if err != nil {
		return pitrInventory{}, err
	}
	if fence.Deleted {
		return pitrInventory{}, ErrResourceDeleted
	}
	source := pitrInventory{detached: make(map[string]bool), folded: make(map[uint64]epochFile)}
	var upper uint64
	for i := len(epochs) - 1; i >= 0; i-- {
		e := epochs[i]
		if fence.JobID != "" && e <= fence.Epoch {
			continue
		}
		// A latest-state seek can skip covered lower levels. Historical
		// recovery requires their original batch ends.
		levels, err := m.listCanonicalLevels(ctx, scope, e)
		if err != nil {
			return pitrInventory{}, err
		}
		var current []epochFile
		var lo, hi uint64
		var first, detached, base epochFile
		for _, level := range celldLevels {
			for _, key := range levels[level] {
				span, ok := parseSegmentSpan(path.Base(key))
				if !ok || span.start == 0 || span.end < span.start {
					return pitrInventory{}, fmt.Errorf("pitr: invalid source range %s", key)
				}
				if upper != 0 && span.end > upper {
					continue
				}
				f := epochFile{key: key, epoch: e, level: int(level), min: span.start, max: span.end}
				current = append(current, f)
				if level == 0 && f.min == 1 && (detached.max == 0 || f.max < detached.max) {
					detached = f
				}
				if lo == 0 || f.min < lo {
					lo = f.min
				}
				hi = max(hi, f.max)
				if f.min == 1 && (base.max == 0 || f.max < base.max) {
					base = f
				}
				if level == 0 && f.min > 1 && (first.min == 0 || f.min < first.min || f.min == first.min && f.max < first.max) {
					first = f
				}
			}
		}
		if len(current) == 0 || upper != 0 && hi != upper {
			continue
		}
		source.files = append(source.files, current...)
		if base.max != 0 && base.max <= last {
			return source, nil
		}
		if first.min != 0 && first.min == first.max {
			raw, err := m.ReadSegment(ctx, first.key)
			if err != nil {
				return pitrInventory{}, err
			}
			h, err := ltx.ValidateNative(raw)
			if err != nil {
				return pitrInventory{}, err
			}
			if h.MinTXID == first.min && h.MaxTXID == first.max && h.WALOffset == 32 && h.WALSize == 0 {
				upper = first.min - 1
				continue
			}
		}
		// A native upload batch may compact the epoch seed together with its
		// first application delta. In a continuation-only epoch, use the
		// canonical first TXID just as the online restore planner does.
		// If Fold concealed the boundary, require the exact predecessor
		// and verify the L0 replay against the Fold image before publishing.
		if first.min > 1 && first.max > first.min {
			if base.max == 0 && lo == first.min {
				upper = first.min - 1
				continue
			}
			if base.max >= first.max && detached.max == 0 && first.min-1 >= last {
				source.folded[e] = base
				upper = first.min - 1
				continue
			}
		}
		if detached.max <= 1 || (first.min > 0 && first.min <= detached.max) {
			return pitrInventory{}, fmt.Errorf("pitr: no continuation before epoch %d", e)
		}
		source.detached[detached.key] = true
		upper = detached.max - 1
	}
	return pitrInventory{}, fmt.Errorf("pitr: missing predecessor for cut %d", last)
}
