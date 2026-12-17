package peer

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
)

const prefixSize = 56
const prefixMagic = "CHPF\x00\x00\x00\x01"
const rolloverMagic = "CHPF\x00\x00\x00\x02"
const maxRanges = 1 << 20

// Sequence numbers are inclusive. Logical byte intervals are half-open.
// saved is derived on read, never trusted from disk.
type coveredRange struct {
	first, last       uint64
	begin, end, saved int64
}
type logPrefix struct {
	seq    uint64
	offset int64
	rolled bool
	ranges []coveredRange
}

func (p logPrefix) size() int64 {
	if len(p.ranges) > 0 {
		return prefixSize + 8 + 32*int64(len(p.ranges))
	}
	if p.seq == 0 {
		return 0
	}
	return prefixSize
}
func (p logPrefix) saved() int64 {
	if len(p.ranges) == 0 {
		return 0
	}
	return p.ranges[len(p.ranges)-1].saved
}
func (p logPrefix) logicalEnd(size int64) int64 {
	return p.offset + size - p.size() + p.saved()
}
func (p logPrefix) lookup(after uint64) (coveredRange, int64) {
	i := sort.Search(len(p.ranges), func(i int) bool { return p.ranges[i].last > after })
	var saved int64
	if i > 0 {
		saved = p.ranges[i-1].saved
	}
	if i < len(p.ranges) && p.ranges[i].first <= after+1 {
		return p.ranges[i], saved
	}
	return coveredRange{}, saved
}

func (p logPrefix) header(dir string) []byte {
	if p.size() == 0 {
		return nil
	}
	b := make([]byte, p.size())
	copy(b, prefixMagic)
	if p.rolled {
		copy(b, rolloverMagic)
	}
	binary.BigEndian.PutUint64(b[8:], p.seq)
	binary.BigEndian.PutUint64(b[16:], uint64(p.offset))
	if len(p.ranges) > 0 {
		b[7] += 2
		binary.BigEndian.PutUint64(b[24:], uint64(len(p.ranges)))
		for i, r := range p.ranges {
			x := b[32+i*32:]
			binary.BigEndian.PutUint64(x, r.first)
			binary.BigEndian.PutUint64(x[8:], r.last)
			binary.BigEndian.PutUint64(x[16:], uint64(r.begin))
			binary.BigEndian.PutUint64(x[24:], uint64(r.end))
		}
	}
	h := sha256.New()
	h.Write([]byte(filepath.Base(dir)))
	h.Write(b[:len(b)-32])
	return h.Sum(b[:len(b)-32])
}

// Read one physical header. Legacy files begin directly with their first frame.
func logStart(f *os.File) (logPrefix, int64, error) {
	var p logPrefix
	b := make([]byte, prefixSize)
	n, err := f.ReadAt(b, 0)
	if err != nil && err != io.EOF {
		return p, 0, err
	}
	if n == 0 || !bytes.Equal(b[:min(4, n)], []byte("CHPF")[:min(4, n)]) {
		return p, 0, nil
	}
	invalid := fmt.Errorf("spool: invalid prefix checkpoint")
	if n != prefixSize || string(b[:7]) != prefixMagic[:7] || b[7] < 1 || b[7] > 4 {
		return p, 0, invalid
	}
	p.rolled = b[7]%2 == 0
	p.seq = binary.BigEndian.Uint64(b[8:])
	p.offset = int64(binary.BigEndian.Uint64(b[16:]))
	if p.offset < 0 || (p.seq == 0) != (p.offset == 0) || p.seq == 0 && (p.rolled || b[7] < 3) {
		return p, 0, invalid
	}
	h := sha256.New()
	h.Write([]byte(filepath.Base(filepath.Dir(f.Name()))))
	h.Write(b[:24])
	if b[7] >= 3 {
		count := binary.BigEndian.Uint64(b[24:])
		if count == 0 || count > maxRanges {
			return p, 0, invalid
		}
		b = append(b, make([]byte, 8+32*count)...)
		if _, err = f.ReadAt(b[prefixSize:], prefixSize); err != nil {
			return p, 0, invalid
		}
		h.Write(b[24 : len(b)-32])
		p.ranges = make([]coveredRange, 0, count)
		seq, pos := p.seq, p.offset
		for i := uint64(0); i < count; i++ {
			x := b[32+i*32:]
			r := coveredRange{first: binary.BigEndian.Uint64(x), last: binary.BigEndian.Uint64(x[8:]), begin: int64(binary.BigEndian.Uint64(x[16:])), end: int64(binary.BigEndian.Uint64(x[24:]))}
			if r.first <= seq || r.last < r.first || r.last == math.MaxUint64 || r.begin < pos || r.end <= r.begin || (r.first == seq+1) != (r.begin == pos) {
				return p, 0, invalid
			}
			r.saved = p.saved() + r.end - r.begin
			p.ranges = append(p.ranges, r)
			seq, pos = r.last, r.end
		}
	}
	if !bytes.Equal(b[len(b)-32:], h.Sum(nil)) {
		return p, 0, invalid
	}
	start := p.size()
	_, err = f.Seek(start, io.SeekStart)
	return p, start, err
}
