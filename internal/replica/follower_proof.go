package replica

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path"

	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"cellhive/internal/restore"
)

// VerifyFollowerSegments requires both a restorable chain and matching content.
// An immutable object can be a group of the original frames. Reproduce that
// group with the same native compactor used by AppendBatch. Each result is
// zero or the exclusive last input position needed to reproduce its group.
func (m *Manager) VerifyFollowerSegments(ctx context.Context, sc cell.Scope, epoch uint64, raw [][]byte) ([]int, error) {
	matched := make([]int, len(raw))
	coverage, err := m.followerCoverage(ctx, sc, epoch)
	if err != nil {
		return matched, err
	}
	if coverage.retired {
		for i := range matched {
			matched[i] = i + 1
		}
		return matched, nil
	}
	if coverage.last == 0 {
		return matched, nil
	}
	type source struct {
		hi      uint64
		indexes []int
	}
	runs := map[uint64]map[uint64]*source{}
	eligible := 0
	var first uint64
	for i, seg := range raw {
		h, err := ltx.ValidateNative(seg)
		if err != nil {
			return nil, err
		}
		if h.MinTXID < coverage.first || h.MaxTXID > coverage.last {
			continue
		}
		eligible++
		if runs[h.MinTXID] == nil {
			runs[h.MinTXID] = map[uint64]*source{}
		}
		if old := runs[h.MinTXID][h.MaxTXID]; old != nil {
			if !bytes.Equal(seg, raw[old.indexes[0]]) {
				return nil, fmt.Errorf("replica: ambiguous follower range starting at %d", h.MinTXID)
			}
			old.indexes = append(old.indexes, i)
		} else {
			runs[h.MinTXID][h.MaxTXID] = &source{h.MaxTXID, []int{i}}
		}
		if first == 0 || first > h.MinTXID {
			first = h.MinTXID
		}
	}
	if first == 0 {
		return matched, nil
	}
	for _, level := range celldLevels {
		if eligible == 0 {
			break
		}
		keys, err := m.ListLevelFrom(ctx, sc, epoch, level, first)
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			span, ok := parseSegmentSpan(path.Base(key))
			if !ok {
				return nil, fmt.Errorf("replica: invalid LTX key %q", key)
			}
			var group []*source
			var readers []io.Reader
			for tx := span.start; ; {
				src := runs[tx][span.end]
				if src == nil {
					for _, candidate := range runs[tx] {
						if candidate.hi <= span.end && (src == nil || candidate.hi > src.hi) {
							src = candidate
						}
					}
				}
				if src == nil || src.hi > span.end {
					group = nil
					break
				}
				group = append(group, src)
				readers = append(readers, bytes.NewReader(raw[src.indexes[0]]))
				if src.hi == span.end {
					break
				}
				tx = src.hi + 1
			}
			if len(group) == 0 {
				continue
			}
			expected := raw[group[0].indexes[0]]
			if len(group) > 1 {
				var buf bytes.Buffer
				if _, err := ltx.CompactNative(&buf, readers); err != nil {
					return nil, err
				}
				expected = buf.Bytes()
			}
			stored, err := m.ReadSegment(ctx, key)
			if err != nil {
				return nil, err
			}
			if !bytes.Equal(expected, stored) {
				return nil, fmt.Errorf("replica: follower contents disagree with %s", key)
			}
			last := 0
			for _, src := range group {
				last = max(last, src.indexes[len(src.indexes)-1]+1)
			}
			for _, src := range group {
				for _, i := range src.indexes {
					if matched[i] == 0 {
						eligible--
					}
					if matched[i] == 0 || last < matched[i] {
						matched[i] = last
					}
				}
			}
		}
	}
	return matched, nil
}

type coverageRange struct {
	first, last uint64
	retired     bool
}

// followerCoverage reads from the authoritative bucket without using the local
// LTX cache. A predecessor's high TXID alone cannot cover a newer epoch.
func (m *Manager) followerCoverage(ctx context.Context, sc cell.Scope, epoch uint64) (coverageRange, error) {
	if epoch == 0 {
		return coverageRange{}, fmt.Errorf("replica: missing follower epoch")
	}
	fence, _, err := m.readResourceFenceFresh(ctx, sc)
	if err != nil {
		return coverageRange{}, err
	}
	if fence.JobID != "" && epoch <= fence.Epoch {
		return coverageRange{retired: true}, nil
	}
	retired, err := m.EpochRetired(ctx, sc, epoch)
	if err != nil {
		return coverageRange{}, err
	}
	if retired {
		return coverageRange{retired: true}, nil
	}
	plan, err := m.nativeRestorePlan(ctx, sc, epoch)
	if err != nil {
		return coverageRange{}, err
	}
	if len(plan) == 0 || plan[len(plan)-1].epoch != epoch {
		return coverageRange{}, nil
	}
	var refs []NativeFileRef
	var lo uint64
	for _, f := range plan {
		refs = append(refs, NativeFileRef{f.key, f.min, f.max})
		if f.epoch == epoch && lo == 0 {
			lo = f.min
		}
	}
	readers, _, close, err := m.OpenNativeFiles(ctx, refs)
	if err != nil {
		return coverageRange{}, err
	}
	defer close()
	cut, err := restore.ValidateChainReaders(readers)
	return coverageRange{first: lo, last: cut}, err
}
