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
	offset := state.prefix.logicalEnd(state.size)
	p := logPrefix{seq: state.last, offset: offset, rolled: true}
	if err := s.replaceSessionLog(dir, path, p, nil, 0); err != nil {
		return err
	}
	state.prefix, state.size, state.tail = p, prefixSize, nil
	return s.syncSessionLogDir(dir)
}

// sessionLogFile exposes both physical logs as one ordered stream. The active
// rollover header is an internal boundary, not a bucket-coverage checkpoint.
type sessionLogFile struct {
	*io.SectionReader
	activePrefix, previousPrefix logPrefix
	active                       *os.File
	previous                     *os.File
	previousSize                 int64
}

// The joined reader hides the active rollover header. The first frame is
// positioned after the predecessor header, even when that file has no header.
func (f *sessionLogFile) start() (logPrefix, int64, error) {
	p := f.activePrefix
	if f.previous != nil {
		p = f.previousPrefix
	}
	start := p.size()
	if f.previous != nil {
		for _, r := range f.activePrefix.ranges {
			r.saved = p.saved() + r.end - r.begin
			p.ranges = append(p.ranges, r)
		}
	}
	_, err := f.Seek(start, io.SeekStart)
	return p, start, err
}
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
	f.activePrefix = p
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
	f.previousPrefix = old
	if old.rolled || old.seq >= p.seq || f.previousSize <= start || old.logicalEnd(f.previousSize) != p.offset {
		return fmt.Errorf("spool: invalid rollover predecessor")
	}
	joined := sessionLogsReader{f.previous, f.active, f.previousSize, p.size()}
	f.SectionReader = io.NewSectionReader(joined, 0, f.previousSize+info.Size()-p.size())
	return nil
}

type sessionLogsReader struct {
	previous, active *os.File
	boundary, start  int64
}

func (r sessionLogsReader) ReadAt(p []byte, off int64) (int, error) {
	if off >= r.boundary {
		return r.active.ReadAt(p, r.start+off-r.boundary)
	}
	if remaining := r.boundary - off; int64(len(p)) > remaining {
		n, err := r.previous.ReadAt(p[:remaining], off)
		if err != nil {
			return n, err
		}
		m, err := r.active.ReadAt(p[n:], r.start)
		return n + m, err
	}
	return r.previous.ReadAt(p, off)
}
