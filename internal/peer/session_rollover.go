package peer

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Rollover retains one predecessor under the same owner session. The active
// header is the commit point: only version 2 headers reference the predecessor.
// The hard link must be durable before that header can become visible.
func (s *Spool) rollSessionLog(dir string, state *sessionLog) error {
	path := filepath.Join(dir, sessionLogName)
	previous := filepath.Join(dir, previousLogName)
	// Commit any prior directory rewrite before touching an orphaned link.
	if _, synced := s.dirs.Load(dir); !synced {
		if err := s.syncSessionLogDir(dir); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	// A failed append may have left unacknowledged bytes past state.size.
	if err = f.Truncate(state.size); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Remove(previous); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Link(path, previous); err != nil {
		return err
	}
	if err := s.syncSessionLogDir(dir); err != nil {
		return err
	}
	offset := state.size
	if state.prefix.seq != 0 {
		offset += state.prefix.offset - prefixSize
	}
	p := logPrefix{seq: state.last, offset: offset, rolled: true}
	if err := s.replaceSessionLog(dir, path, p, nil, 0); err != nil {
		return err
	}
	state.prefix, state.size, state.tail = p, prefixSize, nil
	return s.syncSessionLogDir(dir)
}

func (s *Spool) finishRollover(dir string, state *sessionLog, p logPrefix, activeEnd int64) error {
	if p.seq < state.prefix.seq || p.offset < state.prefix.offset || activeEnd > state.size {
		return fmt.Errorf("spool: inconsistent rollover boundary")
	}
	path := filepath.Join(dir, sessionLogName)
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	size := state.size - activeEnd
	if err := s.replaceSessionLog(dir, path, p, io.NewSectionReader(f, activeEnd, size), size); err != nil {
		return err
	}
	state.prefix, state.size, state.tail = p, prefixSize+size, nil
	if err := s.syncSessionLogDir(dir); err != nil {
		return err
	}
	if state.reclaimPending && size == 0 {
		return s.reclaimSessionLogs(dir)
	}
	if err := os.Remove(filepath.Join(dir, previousLogName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return s.syncSessionLogDir(dir)
}

// sessionLogFile exposes both physical logs as one ordered stream. The active
// rollover header is an internal boundary, not a bucket-coverage checkpoint.
type sessionLogFile struct {
	*io.SectionReader
	active       *os.File
	previous     *os.File
	previousSize int64
}

func (f *sessionLogFile) Name() string { return f.active.Name() }
func (f *sessionLogFile) Close() {
	f.active.Close()
	if f.previous != nil {
		f.previous.Close()
	}
}

func openSessionLog(dir string) (*sessionLogFile, error) {
	f, err := os.Open(filepath.Join(dir, sessionLogName))
	if err != nil {
		return nil, err
	}
	log := &sessionLogFile{active: f}
	if err := log.open(dir); err != nil {
		log.Close()
		return nil, err
	}
	return log, nil
}

func (f *sessionLogFile) open(dir string) error {
	info, err := f.active.Stat()
	if err != nil {
		return err
	}
	p, _, err := logStart(f.active)
	if err != nil {
		return err
	}
	if !p.rolled {
		f.SectionReader = io.NewSectionReader(f.active, 0, info.Size())
		return nil
	}
	f.previous, err = os.Open(filepath.Join(dir, previousLogName))
	if err != nil {
		// A missing active file is allowed for some readers. A missing
		// referenced predecessor must never look like an empty session.
		return fmt.Errorf("spool: rollover predecessor unavailable: %v", err)
	}
	previousInfo, err := f.previous.Stat()
	if err != nil {
		return err
	}
	old, start, err := logStart(f.previous)
	if err != nil {
		return err
	}
	f.previousSize = previousInfo.Size()
	if old.rolled || old.seq >= p.seq || f.previousSize <= start || old.offset+f.previousSize-start != p.offset {
		return fmt.Errorf("spool: invalid rollover predecessor")
	}
	joined := sessionLogsReader{f.previous, f.active, f.previousSize}
	f.SectionReader = io.NewSectionReader(joined, 0, f.previousSize+info.Size()-prefixSize)
	return nil
}

type sessionLogsReader struct {
	previous, active *os.File
	boundary         int64
}

func (r sessionLogsReader) ReadAt(p []byte, off int64) (int, error) {
	if off >= r.boundary {
		return r.active.ReadAt(p, prefixSize+off-r.boundary)
	}
	if remaining := r.boundary - off; int64(len(p)) > remaining {
		n, err := r.previous.ReadAt(p[:remaining], off)
		if err != nil {
			return n, err
		}
		m, err := r.active.ReadAt(p[n:], prefixSize)
		return n + m, err
	}
	return r.previous.ReadAt(p, off)
}
