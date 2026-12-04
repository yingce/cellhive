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
const rolloverMagic = "CHPF\x00\x00\x00\x02"

type logPrefix struct {
	seq    uint64
	offset int64
	rolled bool
}

func (p logPrefix) header(dir string) []byte {
	b := make([]byte, prefixSize)
	copy(b, prefixMagic)
	if p.rolled {
		copy(b, rolloverMagic)
	}
	binary.BigEndian.PutUint64(b[8:], p.seq)
	binary.BigEndian.PutUint64(b[16:], uint64(p.offset))
	sum := sha256.Sum256(append([]byte(filepath.Base(dir)), b[:24]...))
	copy(b[24:], sum[:])
	return b
}

// logStart leaves the file positioned at the first retained record. Old logs
// have neither a header nor a discarded prefix.
type sessionReader interface {
	io.ReadSeeker
	io.ReaderAt
	Name() string
}

func logStart(f sessionReader) (logPrefix, int64, error) {
	var p logPrefix
	var b [prefixSize]byte
	n, err := f.ReadAt(b[:], 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return p, 0, err
	}
	if n > 0 && n < len(prefixMagic) && bytes.Equal(b[:n], []byte(prefixMagic[:n])) {
		return p, 0, fmt.Errorf("spool: truncated prefix checkpoint")
	}
	if n < 8 || (string(b[:8]) != prefixMagic && string(b[:8]) != rolloverMagic) {
		return p, 0, nil
	}
	p.rolled = string(b[:8]) == rolloverMagic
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
		pending, err := sessionMarkerExists(path, reclaimPendingName)
		if err != nil {
			return err
		}
		if pending {
			s.sessionLogs.LoadOrStore(path, &sessionLog{})
			continue
		}
		info, err := os.Stat(filepath.Join(path, sessionLogName))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		// A rolled active file can be small while its predecessor still
		// needs proof. An orphan left by a committed rewrite is harmless.
		_, oldErr := os.Stat(filepath.Join(path, previousLogName))
		if oldErr != nil && !errors.Is(oldErr, os.ErrNotExist) {
			return oldErr
		}
		if info.Size() >= sessionCompactAt || oldErr == nil {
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

func (s *Spool) compact(ctx context.Context, dir string, threshold int64, proof Coverage) (retErr error) {
	var proofErr error
	defer func() {
		if proofErr != nil {
			retErr = errors.Join(retErr, proofErr)
		}
	}()

	mu := s.sessionDirMu(dir)
	mu.Lock()
	v, ok := s.sessionLogs.Load(dir)
	if !ok {
		mu.Unlock()
		return nil
	}
	state := v.(*sessionLog)
	if state.loaded && !state.reclaimPending && !state.prefix.rolled && state.size < threshold {
		mu.Unlock()
		return nil
	}
	if !state.loaded {
		if err := loadSessionState(dir, state); err != nil {
			mu.Unlock()
			return err
		}
	}
	prefix, session, pending := state.prefix, state.id, state.reclaimPending
	sealed, err := sessionMarkerExists(dir, sealName)
	if err == nil && sealed && state.reclaimPending && !prefix.rolled && state.size <= prefixSize {
		err = s.reclaimSessionLogs(dir)
		mu.Unlock()
		return err
	}
	if err != nil || !state.reclaimPending && !prefix.rolled && (sealed || state.size < threshold) {
		mu.Unlock()
		return err
	}
	if session == "" {
		session = filepath.Base(dir) // Legacy log directories did not store the session ID.
	}
	size := state.size
	path := filepath.Join(dir, sessionLogName)
	f, err := openSessionLog(dir)
	if err == nil && prefix.rolled {
		size += f.previousSize - prefixSize
	}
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
		if err == nil && len(matches) != len(segs) {
			err = fmt.Errorf("incomplete proof response")
		}
		if err == nil {
			for i, end := range matches {
				if end < 0 || end > len(segs) || (end != 0 && end <= i) {
					err = fmt.Errorf("invalid verification group")
					break
				}
			}
		}
		if err != nil {
			proofErr = errors.Join(proofErr, fmt.Errorf("spool: proof session=%s scope=%s epoch=%d: %w", session, k.scope, k.epoch, err))
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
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
		matches := verified[fr.key]
		if matches == nil {
			break
		}
		for _, last := range matches[fr.first : fr.first+fr.count] {
			if last == 0 {
				break prefixFrames
			}
			requiredFrame = max(requiredFrame, locations[fr.key][last-1])
		}
		if i >= requiredFrame {
			end = fr.end
			p.seq = fr.seq
		}
	}
	p.offset += end - start
	if end == start || (!prefix.rolled && !pending && proofErr == nil && end-start < threshold/2) {
		return nil
	}
	mu.Lock()
	defer mu.Unlock()
	// Seal/reclaim or another compaction may have won while we read the proof.
	if current, err := sessionMarkerExists(dir, sealName); err != nil || current != sealed {
		return err
	}
	if state.prefix != prefix {
		return nil
	}
	if same, err := sameSessionFile(f.active, path); !same || err != nil {
		return err
	}
	if prefix.rolled {
		previous := filepath.Join(dir, previousLogName)
		if same, err := sameSessionFile(f.previous, previous); !same || err != nil {
			return err
		}
		if end >= f.previousSize {
			activeEnd := prefixSize + end - f.previousSize
			return s.finishRollover(dir, state, p, activeEnd)
		}
		size := f.previousSize - end
		if err := s.replaceSessionLog(dir, previous, p, io.NewSectionReader(f.previous, end, size), size); err != nil {
			return err
		}
		state.tail = nil
		return s.syncSessionLogDir(dir)
	}
	suffix := state.size - end
	if suffix < 0 {
		return fmt.Errorf("spool: compact source shrank")
	}
	if err := s.replaceSessionLog(dir, path, p, io.NewSectionReader(f.active, end, suffix), suffix); err != nil {
		return err
	}
	state.size = prefixSize + suffix
	state.prefix = p
	state.tail = nil
	if sealed && state.reclaimPending && suffix == 0 {
		return s.reclaimSessionLogs(dir)
	}
	return s.syncSessionLogDir(dir)
}

func sessionMarkerExists(dir, name string) (bool, error) {
	_, err := os.Stat(filepath.Join(dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func sameSessionFile(f *os.File, path string) (bool, error) {
	current, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	old, err := f.Stat()
	return err == nil && os.SameFile(old, current), err
}

// replaceSessionLog publishes a synced file. Callers update in-memory state
// after the rename, even if the subsequent directory sync fails.
func (s *Spool) replaceSessionLog(dir, path string, p logPrefix, src io.Reader, size int64) error {
	tmp := path + ".compact"
	out, err := os.OpenFile(tmp, os.O_TRUNC|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	if _, err = out.Write(p.header(dir)); err == nil && size > 0 {
		_, err = io.CopyN(out, src, size)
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
	return os.Rename(tmp, path)
}

func (s *Spool) syncSessionLogDir(dir string) error {
	s.dirs.Delete(dir)
	if err := s.syncDir(dir); err != nil {
		return err
	}
	s.dirs.Store(dir, struct{}{})
	return nil
}
