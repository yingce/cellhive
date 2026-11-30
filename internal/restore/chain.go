package restore

import (
	"bytes"
	"fmt"
	"io"
	"iter"
	"sort"

	"cellhive/internal/ltx"
)

// selectNativeChain selects a complete snapshot and the longest contiguous
// native suffix. Epoch clipping belongs to replica's path-based planner, never
// to a private field or marker in the LTX bytes.
func selectNativeChain(headers []ltx.NativeHeader) ([]int, uint64, error) {
	base := -1
	for i, h := range headers {
		if h.MinTXID == 0 || h.MaxTXID < h.MinTXID {
			return nil, 0, fmt.Errorf("restore: invalid native range")
		}
		if h.IsSnapshot() && (base < 0 || h.MaxTXID > headers[base].MaxTXID) {
			base = i
		}
	}
	if base < 0 {
		return nil, 0, fmt.Errorf("restore: no snapshot in native chain")
	}
	current := headers[base].MaxTXID
	order := []int{base}
	candidates := make([]int, 0, len(headers))
	for i, h := range headers {
		if !h.IsSnapshot() {
			candidates = append(candidates, i)
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		a, b := headers[candidates[i]], headers[candidates[j]]
		if a.MinTXID != b.MinTXID {
			return a.MinTXID < b.MinTXID
		}
		return a.MaxTXID > b.MaxTXID
	})
	pos := 0
	for current != ^uint64(0) {
		best := -1
		for pos < len(candidates) && headers[candidates[pos]].MinTXID <= current+1 {
			i := candidates[pos]
			pos++
			if headers[i].MaxTXID > current && (best < 0 || headers[i].MaxTXID > headers[best].MaxTXID) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		order = append(order, best)
		current = headers[best].MaxTXID
	}
	if pos < len(candidates) {
		return nil, 0, fmt.Errorf("restore: missing transaction after %d", current)
	}
	return order, current, nil
}

// ValidateChain proves a native restore cut without retaining page contents.
// A contiguous TXID range is insufficient: every final non-lock database page
// must be present. Memory is bounded by page identities, not database bytes.
func ValidateChain(segments [][]byte) error {
	_, err := ValidateChainReaders(segmentReaders(segments))
	return err
}

func segmentReaders(segments [][]byte) []io.Reader {
	readers := make([]io.Reader, len(segments))
	for i, raw := range segments {
		readers[i] = bytes.NewReader(raw)
	}
	return readers
}

// ValidateChainReaders validates a native chain without retaining input bodies.
// The caller owns and must close all input streams. Returns the proven cut.
func ValidateChainReaders(readers []io.Reader) (uint64, error) {
	cut, err := walkChain(selectedDecoders(readers), nil)
	return cut.MaxTXID, err
}

func selectedDecoders(readers []io.Reader) iter.Seq2[*ltx.NativeDecoder, error] {
	return func(yield func(*ltx.NativeDecoder, error) bool) {
		headers := make([]ltx.NativeHeader, len(readers))
		decoders := make([]*ltx.NativeDecoder, len(readers))
		for i, r := range readers {
			d, err := ltx.NewNativeDecoder(r)
			if err != nil {
				yield(nil, fmt.Errorf("restore: native header %d: %w", i, err))
				return
			}
			decoders[i], headers[i] = d, d.Header
		}
		order, _, err := selectNativeChain(headers)
		if err != nil {
			yield(nil, err)
			return
		}
		for _, i := range order {
			if !yield(decoders[i], nil) {
				return
			}
			decoders[i] = nil
		}
	}
}

// walkChain decodes each selected page once. Until the trailer and final
// coverage checks succeed, any page delivered to visit is provisional.
func walkChain(segments iter.Seq2[*ltx.NativeDecoder, error], visit func(ltx.WALPage) error) (ltx.NativeHeader, error) {
	var cut ltx.NativeHeader
	pages := make(map[uint32]struct{})
	for d, err := range segments {
		if err != nil {
			return ltx.NativeHeader{}, err
		}
		h := d.Header
		if cut.PageSize == 0 {
			if !h.IsSnapshot() {
				return ltx.NativeHeader{}, fmt.Errorf("restore: no native snapshot")
			}
		} else {
			if h.IsSnapshot() || h.MinTXID-1 > cut.MaxTXID || h.MaxTXID <= cut.MaxTXID {
				return ltx.NativeHeader{}, fmt.Errorf("restore: invalid continuation after %d", cut.MaxTXID)
			}
			if cut.PageSize != h.PageSize {
				return ltx.NativeHeader{}, fmt.Errorf("restore: page size mismatch")
			}
		}
		if h.Commit < cut.Commit {
			for pg := range pages {
				if pg > h.Commit {
					delete(pages, pg)
				}
			}
		}
		cut = h
		for {
			p, err := d.ReadPage()
			if err == io.EOF {
				break
			}
			if err != nil {
				return ltx.NativeHeader{}, err
			}
			pages[p.PageNo] = struct{}{}
			if visit != nil {
				if err := visit(p); err != nil {
					return ltx.NativeHeader{}, err
				}
			}
		}
	}
	if cut.PageSize == 0 {
		return ltx.NativeHeader{}, fmt.Errorf("restore: no native snapshot")
	}
	expected := uint64(cut.Commit)
	if uint64(0x40000000)/uint64(cut.PageSize)+1 <= uint64(cut.Commit) {
		expected--
	}
	if uint64(len(pages)) != expected {
		return ltx.NativeHeader{}, fmt.Errorf("restore: incomplete page coverage: have %d want %d", len(pages), expected)
	}
	return cut, nil
}
