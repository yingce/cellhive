package peer

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"cellhive/internal/cell"
)

const sessionCompactAt = 64 << 20
const sessionLimit = 512 << 20
const prefixSize = 56
const prefixMagic = "CHPF\x00\x00\x00\x01"

type logPrefix struct {
	seq    uint64
	offset int64
}

func (p logPrefix) header(dir string) []byte {
	b := make([]byte, prefixSize)
	copy(b, prefixMagic)
	binary.BigEndian.PutUint64(b[8:], p.seq)
	binary.BigEndian.PutUint64(b[16:], uint64(p.offset))
	sum := sha256.Sum256(append([]byte(filepath.Base(dir)), b[:24]...))
	copy(b[24:], sum[:])
	return b
}

// logStart leaves the file positioned at the first retained record. Old logs
// have neither a header nor a discarded prefix.
func logStart(f *os.File) (logPrefix, int64, error) {
	var p logPrefix
	var b [prefixSize]byte
	n, err := f.ReadAt(b[:], 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return p, 0, err
	}
	if n > 0 && n < len(prefixMagic) && bytes.Equal(b[:n], []byte(prefixMagic[:n])) {
		return p, 0, fmt.Errorf("spool: truncated prefix checkpoint")
	}
	if n < 8 || string(b[:8]) != prefixMagic {
		return p, 0, nil
	}
	p.seq = binary.BigEndian.Uint64(b[8:])
	p.offset = int64(binary.BigEndian.Uint64(b[16:]))
	if n != prefixSize || p.seq == 0 || p.offset <= 0 || !bytes.Equal(b[:], p.header(filepath.Dir(f.Name()))) {
		return p, 0, fmt.Errorf("spool: invalid prefix checkpoint")
	}
	_, err = f.Seek(prefixSize, io.SeekStart)
	return p, prefixSize, err
}

type scopeEpoch struct {
	scope cell.Scope
	epoch uint64
}

// Coverage returns one exclusive proof-group end per input, or zero when
// its bytes are still required for recovery.
type Coverage func(context.Context, cell.Scope, uint64, [][]byte) ([]int, error)

// Recover the work list from disk once. Hashed session names are sufficient
// for local GC; there is no bucket listing or peer discovery on append.
func (s *Spool) discoverLargeSessions() error {
	root := filepath.Join(s.Dir, "_sessions")
	dirs, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, dir := range dirs {
		if !dir.IsDir() || len(dir.Name()) != sha256.Size*2 {
			continue
		}
		if _, err := hex.DecodeString(dir.Name()); err != nil {
			continue
		}
		path := filepath.Join(root, dir.Name())
		info, err := os.Stat(filepath.Join(path, sessionLogName))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if info.Size() >= sessionCompactAt {
			s.sessionLogs.LoadOrStore(path, &sessionLog{})
		}
	}
	return nil
}
func (s *Spool) RunCompaction(ctx context.Context, proof Coverage, log *slog.Logger) {
	if err := s.discoverLargeSessions(); err != nil {
		log.Warn("discover peer spool backlog", "err", err)
	}
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		s.sessionLogs.Range(func(key, value any) bool {
			dir := key.(string)
			if err := s.compact(ctx, dir, sessionCompactAt, proof); err != nil && ctx.Err() == nil {
				log.Warn("peer spool compaction deferred", "dir", dir, "err", err)
			}
			return ctx.Err() == nil
		})
	}
}

func (s *Spool) compact(ctx context.Context, dir string, threshold int64, proof Coverage) error {
	mu := s.sessionDirMu(dir)
	mu.Lock()
	v, ok := s.sessionLogs.Load(dir)
	if !ok || v.(*sessionLog).loaded && v.(*sessionLog).size < threshold {
		mu.Unlock()
		return nil
	}
	if _, err := os.Stat(filepath.Join(dir, sealName)); err == nil {
		mu.Unlock()
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		mu.Unlock()
		return err
	}
	if !v.(*sessionLog).loaded {
		state := v.(*sessionLog)
		last, size, err := loadSessionState(dir)
		if err != nil {
			mu.Unlock()
			return err
		}
		state.loaded, state.last, state.size = true, last, size
	}
	size := v.(*sessionLog).size
	path := filepath.Join(dir, sessionLogName)
	f, err := os.Open(path)
	mu.Unlock()
	if err != nil {
		return err
	}
	defer f.Close()
	p, start, err := logStart(f)
	if err != nil {
		return err
	}
	// Inspect only fully acknowledged bytes from this view. Incoming appends may
	// proceed during bucket I/O. Sequence and byte cursors remain absolute.
	r := bufio.NewReader(io.LimitReader(f, size-start))
	type frame struct {
		end          int64
		seq          uint64
		key          scopeEpoch
		first, count int
	}
	var frames []frame
	inputs := map[scopeEpoch][][]byte{}
	end := start
	for end < size && end-start < 2*sessionCompactAt {
		if err := ctx.Err(); err != nil {
			return err
		}
		var hdr [12]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return err
		}
		n := int64(binary.BigEndian.Uint32(hdr[:4]))
		seq := binary.BigEndian.Uint64(hdr[4:])
		if n < 18 || n+4 > size-end || n > 128<<20 || seq != p.seq+uint64(len(frames))+1 {
			return fmt.Errorf("spool: invalid compact frame at %d", end)
		}
		raw := make([]byte, n-8)
		if _, err := io.ReadFull(r, raw); err != nil {
			return err
		}
		fragment, err := decodeSessionFragment(seq, raw)
		if err != nil {
			return err
		}
		sc, err := cell.ParseScope(fragment.Scope)
		if err != nil {
			return err
		}
		k := scopeEpoch{sc, fragment.Epoch}
		end += n + 4
		frames = append(frames, frame{end, seq, k, len(inputs[k]), len(fragment.Segments)})
		inputs[k] = append(inputs[k], fragment.Segments...)
	}
	verified := map[scopeEpoch][]int{}
	for k, segs := range inputs {
		matches, err := proof(ctx, k.scope, k.epoch, segs)
		if err != nil {
			return err
		}
		if len(matches) != len(segs) {
			return fmt.Errorf("spool: incomplete proof response")
		}
		verified[k] = matches
	}
	// Keep every group reproducible after a partial trim, even when another
	// scope's unconfirmed frame is interleaved with the group.
	locations := map[scopeEpoch][]int{}
	for i, fr := range frames {
		for range fr.count {
			locations[fr.key] = append(locations[fr.key], i)
		}
	}
	end = start
	requiredFrame := 0
prefixFrames:
	for i, fr := range frames {
		for _, last := range verified[fr.key][fr.first : fr.first+fr.count] {
			if last == 0 {
				break prefixFrames
			}
			if last < 0 || last > len(locations[fr.key]) {
				return fmt.Errorf("spool: invalid verification group")
			}
			requiredFrame = max(requiredFrame, locations[fr.key][last-1])
		}
		if i >= requiredFrame {
			end = fr.end
			p.seq = fr.seq
		}
	}
	p.offset += end - start
	if end == start || end-start < threshold/2 {
		return nil
	}
	mu.Lock()
	defer mu.Unlock()
	// Seal/reclaim or another compaction may have won while we read the proof.
	if _, err := os.Stat(filepath.Join(dir, sealName)); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	orig, err := f.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(orig, info) {
		return nil
	}
	state := v.(*sessionLog)
	suffix := state.size - end
	if suffix < 0 {
		return fmt.Errorf("spool: compact source shrank")
	}
	tmp := path + ".compact"
	out, err := os.OpenFile(tmp, os.O_TRUNC|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	if _, err = out.Write(p.header(dir)); err == nil {
		_, err = io.CopyN(out, io.NewSectionReader(f, end, suffix), suffix)
	}
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	state.size = prefixSize + suffix
	state.tail = nil
	// A failed directory sync must be retried before acknowledging another append.
	s.dirs.Delete(dir)
	return s.syncDir(dir)
}
