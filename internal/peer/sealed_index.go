package peer

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"

	"cellhive/internal/cell"
)

// A sealed log is immutable except for verified compaction. Index
// physical positions only while both files still match. The session lock
// excludes rewrites and reclamation throughout construction and reads.
type sealedIndex struct {
	active, previous os.FileInfo
	final            uint64
	end              int64
	scopes           map[string][]frameRef
}
type frameRef struct {
	seq   uint64
	pos   int64
	size  int64
	saved int64
}

func sameLog(a, b os.FileInfo) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

func (s *Spool) indexForSeal(dir string, f *sessionLogFile, p logPrefix, start int64, final uint64) (*sealedIndex, error) {
	data, err := os.ReadFile(filepath.Join(dir, sealName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	sealed, err := strconv.ParseUint(string(data), 10, 64)
	if err != nil {
		return nil, err
	}
	if sealed < final || p.seq > sealed {
		return nil, fmt.Errorf("spool: inconsistent sealed sequence")
	}
	if sealed != final {
		return nil, nil
	} // A live reader may hold an earlier head.
	active, err := f.active.Stat()
	if err != nil {
		return nil, err
	}
	var prev os.FileInfo
	if f.previous != nil {
		prev, err = f.previous.Stat()
		if err != nil {
			return nil, err
		}
	}
	v, _ := s.sessionLogs.LoadOrStore(dir, &sessionLog{})
	state := v.(*sessionLog)
	if idx := state.index; idx != nil && idx.final == final && sameLog(active, idx.active) && sameLog(prev, idx.previous) {
		return idx, nil
	}
	state.index = nil
	idx := &sealedIndex{active: active, previous: prev, final: final, end: start, scopes: map[string][]frameRef{}}
	// Bound retained metadata even for pathological tiny frames. An oversized
	// session uses the existing sequential reader for all subsequent pages.
	budget := 32 << 20
	for seq := p.seq; seq < final; seq++ {
		gap, saved := p.lookup(seq)
		if gap.last != 0 {
			if gap.first != seq+1 || gap.last > final || gap.begin != p.offset+idx.end-start+saved {
				return nil, fmt.Errorf("spool: invalid sealed coverage")
			}
			seq = gap.last - 1
			continue
		}
		var h [14]byte
		if _, err := f.ReadAt(h[:], idx.end); err != nil {
			return nil, fmt.Errorf("spool: incomplete sealed frame after %d: %w", seq, err)
		}
		size := int64(binary.BigEndian.Uint32(h[:4])) + 4
		n := int(binary.BigEndian.Uint16(h[12:]))
		if binary.BigEndian.Uint64(h[4:12]) != seq+1 || n == 0 || size > (128<<20)+4 || size < int64(n+22) || size > f.Size()-idx.end {
			return nil, fmt.Errorf("spool: invalid sealed frame after %d", seq)
		}
		name := make([]byte, n)
		if _, err := f.ReadAt(name, idx.end+14); err != nil {
			return nil, err
		}
		key := string(name)
		// Charge frame positions (including slice growth) for every frame,
		// but retain a scope key only once per distinct cell.
		budget -= 64
		if _, seen := idx.scopes[key]; !seen {
			if _, err := cell.ParseScope(key); err != nil {
				return nil, err
			}
			budget -= n + 160
		}
		if budget < 0 {
			idx.scopes = nil
			break
		}
		idx.scopes[key] = append(idx.scopes[key], frameRef{seq + 1, idx.end, size, saved})
		idx.end += size
	}
	idx.end += p.saved()
	state.index = idx
	return idx, nil
}

func (idx *sealedIndex) page(f *sessionLogFile, scope string, after uint64, base int64, maxRecords, maxBytes int) ([]SessionFragment, uint64, int64, error) {
	refs := idx.scopes[scope]
	i := sort.Search(len(refs), func(i int) bool { return refs[i].seq > after })
	var out []SessionFragment
	used := 0
	for _, ref := range refs[i:] {
		if (maxRecords > 0 && len(out) >= maxRecords) || (maxBytes > 0 && used >= maxBytes) {
			return out, ref.seq - 1, base + ref.pos + ref.saved, nil
		}
		raw := make([]byte, ref.size-12)
		if _, err := f.ReadAt(raw, ref.pos+12); err != nil {
			return nil, 0, 0, err
		}
		frag, err := decodeSessionFragment(ref.seq, raw)
		if err != nil {
			return nil, 0, 0, err
		}
		if frag.Scope != scope {
			return nil, 0, 0, fmt.Errorf("spool: sealed index scope mismatch")
		}
		out = append(out, frag)
		used += len(raw)
	}
	return out, idx.final, base + idx.end, nil
}
