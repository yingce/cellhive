package peer

import (
	"bufio"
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

const sessionCompactAt = 8 << 20
const sessionLimit = 512 << 20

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
		if info.Size() > prefixSize || oldErr == nil {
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
	var nextSmall time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		threshold := int64(sessionCompactAt)
		if now := time.Now(); !now.Before(nextSmall) {
			threshold = 1
			nextSmall = now.Add(5 * time.Minute)
		}
		s.sessionLogs.Range(func(key, value any) bool {
			dir := key.(string)
			if err := s.compact(ctx, dir, threshold, proof); err != nil && ctx.Err() == nil {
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
	if state.loaded && !state.reclaimPending && !state.prefix.rolled && (state.size < threshold || state.size == state.prefix.size()) {
		mu.Unlock()
		return nil
	}
	if !state.loaded {
		if err := loadSessionState(dir, state); err != nil {
			mu.Unlock()
			return err
		}
	}
	prefix, session := state.prefix, state.id
	sealed, err := sessionMarkerExists(dir, sealName)
	if err == nil && sealed && state.reclaimPending && !prefix.rolled && state.size <= prefixSize {
		err = s.reclaimSessionLogs(dir)
		mu.Unlock()
		return err
	}
	if err != nil || !state.reclaimPending && !prefix.rolled && (state.size < threshold || state.size == state.prefix.size()) {
		mu.Unlock()
		return err
	}
	if session == "" {
		session = filepath.Base(dir) // Legacy log directories did not store the session ID.
	}
	activeSize := state.size
	size := activeSize
	last := state.last
	f, err := openSessionLog(dir)
	if err == nil && prefix.rolled {
		size += f.previousSize - prefix.size()
	}
	mu.Unlock()
	if err != nil {
		return err
	}
	defer f.Close()
	p, start, err := f.start()
	if err != nil {
		return err
	}
	active := &compactPlan{file: f.active, original: prefix, prefix: logPrefix{seq: prefix.seq, offset: prefix.offset, rolled: prefix.rolled}}
	plan := active
	var previous *compactPlan
	if prefix.rolled {
		old := f.previousPrefix
		previous = &compactPlan{file: f.previous, original: old, prefix: logPrefix{seq: p.seq, offset: p.offset}}
		plan = previous
	}
	// Verify bounded windows without holding the append lock. The plan keeps
	// only copy intervals, never the payloads of earlier windows.
	r := bufio.NewReader(io.LimitReader(f, size-start))
	pos, seq, logical := start, p.seq, p.offset
	for seq < last {
		var frames []proofFrame
		inputs := map[scopeEpoch][][]byte{}
		window := pos
		for seq < last && pos-window < 128<<20 {
			if err := ctx.Err(); err != nil {
				return err
			}
			if previous != nil && seq == prefix.seq {
				if pos != f.previousSize || logical != prefix.offset {
					return fmt.Errorf("spool: bad rotation cursor")
				}
				plan = active
			}
			if gap, _ := p.lookup(seq); gap.last != 0 {
				if gap.first != seq+1 || gap.begin != logical || gap.last > last {
					return fmt.Errorf("spool: misplaced coverage")
				}
				frames = append(frames, proofFrame{plan: plan, span: gap})
				seq, logical = gap.last, gap.end
				continue
			}
			var hdr [12]byte
			if _, err := io.ReadFull(r, hdr[:]); err != nil {
				return err
			}
			n := int64(binary.BigEndian.Uint32(hdr[:4]))
			seq++
			if n < 18 || n+4 > size-pos || n > 128<<20 || binary.BigEndian.Uint64(hdr[4:]) != seq {
				return fmt.Errorf("spool: invalid compact frame at %d", pos)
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
			off := pos
			if previous != nil && plan == active {
				off = pos - f.previousSize + prefix.size()
			}
			frames = append(frames, proofFrame{plan: plan, span: coveredRange{first: seq, last: seq, begin: logical, end: logical + n + 4}, pos: off, key: k, first: len(inputs[k]), count: len(fragment.Segments)})
			inputs[k] = append(inputs[k], fragment.Segments...)
			pos += n + 4
			logical += n + 4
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
		selectVerified(frames, verified)
	}
	if pos != size || logical != prefix.logicalEnd(activeSize) {
		return fmt.Errorf("spool: compact size mismatch")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if active.removed == 0 && (previous == nil || previous.removed == 0) {
		return nil
	}
	mu.Lock()
	defer mu.Unlock()
	if current, err := sessionMarkerExists(dir, sealName); err != nil || current != sealed {
		return err
	}
	if current, ok := s.sessionLogs.Load(dir); !ok || current != state || state.size < activeSize {
		return nil
	}
	if same, err := sameSessionFile(f.active, filepath.Join(dir, sessionLogName)); !same || err != nil {
		return err
	}
	if previous != nil {
		if same, err := sameSessionFile(f.previous, filepath.Join(dir, previousLogName)); !same || err != nil {
			return err
		}
	}
	detach := previous != nil && previous.prefix.seq == prefix.seq
	if detach {
		active.prefix.rolled = false
		active.foldPrefix()
	} else if previous != nil && previous.removed > 0 {
		if _, err := previous.publish(s, dir, f.previousSize); err != nil {
			return err
		}
		state.tail, state.index = nil, nil
		if err := s.syncSessionLogDir(dir); err != nil {
			return err
		}
	}
	if !detach && active.removed == 0 {
		return nil
	}
	newSize, err := active.publish(s, dir, state.size)
	if err != nil {
		return err
	}
	state.size, state.prefix, state.tail, state.index = newSize, active.prefix, nil, nil
	if err := s.syncSessionLogDir(dir); err != nil {
		return err
	}
	if sealed && state.reclaimPending && !state.prefix.rolled && state.size == prefixSize {
		return s.reclaimSessionLogs(dir)
	}
	if detach {
		if err := os.Remove(filepath.Join(dir, previousLogName)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return s.syncSessionLogDir(dir)
	}
	return nil
}

type proofFrame struct {
	plan         *compactPlan
	span         coveredRange
	pos          int64
	key          scopeEpoch
	first, count int
}

// Only drop a whole frame and all frames needed to reproduce its proof.
// A failed group cannot block independent groups in the same window.
func selectVerified(frames []proofFrame, verified map[scopeEpoch][]int) {
	type group struct {
		end     int
		failed  bool
		members []int
	}
	groups := map[scopeEpoch]*group{}
	drop := make([]bool, len(frames))
	for i, fr := range frames {
		if fr.count == 0 {
			drop[i] = true
			continue
		}
		matches := verified[fr.key]
		if matches == nil {
			continue
		}
		g := groups[fr.key]
		if g == nil {
			g = &group{}
			groups[fr.key] = g
		}
		g.members = append(g.members, i)
		for _, end := range matches[fr.first : fr.first+fr.count] {
			if end == 0 {
				g.failed = true
			}
			g.end = max(g.end, end)
		}
		if fr.first+fr.count >= g.end {
			if !g.failed {
				for _, j := range g.members {
					drop[j] = true
				}
			}
			g.members = g.members[:0]
			g.failed = false
		}
	}
	for i, fr := range frames {
		if drop[i] {
			fr.plan.cover(fr)
		}
	}
}

type compactPlan struct {
	file             *os.File
	original, prefix logPrefix
	cuts             [][2]int64
	removed          int64
}

func (c *compactPlan) cover(fr proofFrame) {
	r := fr.span
	if fr.count > 0 {
		end := fr.pos + r.end - r.begin
		if n := len(c.cuts); n > 0 && c.cuts[n-1][1] == fr.pos {
			c.cuts[n-1][1] = end
		} else {
			c.cuts = append(c.cuts, [2]int64{fr.pos, end})
		}
		c.removed += end - fr.pos
	}
	p := &c.prefix
	if !p.rolled && p.seq+1 == r.first {
		p.seq, p.offset = r.last, r.end
		return
	}
	r.saved = p.saved() + r.end - r.begin
	if n := len(p.ranges); n > 0 && p.ranges[n-1].last+1 == r.first {
		old := &p.ranges[n-1]
		old.last, old.end, old.saved = r.last, r.end, r.saved
	} else {
		p.ranges = append(p.ranges, r)
	}
}
func (c *compactPlan) foldPrefix() {
	p := &c.prefix
	if len(p.ranges) == 0 || p.ranges[0].first != p.seq+1 {
		return
	}
	first := p.ranges[0]
	p.seq, p.offset = first.last, first.end
	p.ranges = p.ranges[1:]
	for i := range p.ranges {
		p.ranges[i].saved -= first.saved
	}
}

func (c *compactPlan) publish(s *Spool, dir string, size int64) (int64, error) {
	pos := c.original.size()
	payload := size - pos - c.removed
	if c.prefix.logicalEnd(payload+c.prefix.size()) != c.original.logicalEnd(size) || payload < 0 || len(c.prefix.ranges) > maxRanges || payload+c.prefix.size() > s.maxSessionBytes {
		return 0, fmt.Errorf("spool: invalid compact size")
	}
	var parts []io.Reader
	for _, cut := range c.cuts {
		if cut[0] < pos || cut[1] > size {
			return 0, fmt.Errorf("spool: invalid compact interval")
		}
		if cut[0] > pos {
			parts = append(parts, io.NewSectionReader(c.file, pos, cut[0]-pos))
		}
		pos = cut[1]
	}
	if pos < size {
		parts = append(parts, io.NewSectionReader(c.file, pos, size-pos))
	}
	if err := s.replaceSessionLog(dir, c.file.Name(), c.prefix, io.MultiReader(parts...), payload); err != nil {
		return 0, err
	}
	return c.prefix.size() + payload, nil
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
