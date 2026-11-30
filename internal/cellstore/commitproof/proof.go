// Package commitproof tracks the committed WAL prefix of a cell writer. It observes SQLite commits, not local fsync or replication
// durability. It supports ordinary file-backed main databases only.
package commitproof

/*
int cellhive_commitproof_register(void);
*/
import "C"

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"cellhive/internal/wal"
	_ "github.com/mattn/go-sqlite3"
)

// Register must precede opening observer connections. It registers an opt-in
// SQL function via SQLite's public auto-extension entrypoint, which receives
// sqlite3* directly. It does not install hooks on unobserved connections.
func Register() error {
	if rc := C.cellhive_commitproof_register(); rc != 0 {
		return fmt.Errorf("commitproof: auto extension: %d", rc)
	}
	return nil
}

// Observer is connection-local and not concurrent-safe. The caller MUST exclude
// all other writers/checkpointers before COMMIT until Sample returns, and retain
// a real SQLite reader pin from before COMMIT through proof consumption. The WAL
// hook runs AFTER SQLite releases its writer lock, not inside that lock.
// ALL main-database writes in this lineage must use this physical connection;
// a per-connection hook cannot observe commits made by another connection.
// Never change wal_autocheckpoint or hooks after Enable. Use a dedicated host
// connection, not one on which tenants can call or replace native functions.
type Observer struct {
	conn     *sql.Conn
	path     string
	last     *Proof
	identity []byte
}

// ErrNoCommit is not a successful zero cut. The verified physical connection
// has observed no WAL commit in this era; no-op tickets need a proved baseline.
var ErrNoCommit = errors.New("commitproof: no observed WAL commit")

// Enable starts a fresh observation lineage after connection pragmas have run.
// It does not infer a baseline from pre-existing WAL bytes or a checkpoint.
func Enable(ctx context.Context, conn *sql.Conn) (*Observer, error) {
	var path string
	if err := conn.QueryRowContext(ctx, "SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
		return nil, err
	}
	if path == "" {
		return nil, errors.New("commitproof: file-backed main required")
	}
	var sequence int64
	var identity []byte
	if err := conn.QueryRowContext(ctx, "SELECT _cf_commitproof(0), _cf_commitproof(3)").Scan(&sequence, &identity); err != nil {
		return nil, err
	}
	if sequence != 0 {
		return nil, errors.New("commitproof: observation already started")
	}
	return &Observer{conn: conn, path: path + "-wal", identity: identity}, nil
}

// Reset starts an observation era on the SAME exclusive writer connection.
// The caller must first prove the complete current cut and exclude all writers
// through reset and reader-pin installation. Reset is not a durability proof,
// does not infer a baseline, and cannot repair lost hook provenance.
func Reset(ctx context.Context, conn *sql.Conn) (*Observer, error) {
	var sequence int64
	if err := conn.QueryRowContext(ctx, "SELECT _cf_commitproof(4)").Scan(&sequence); err != nil {
		return nil, err
	}
	return Enable(ctx, conn)
}

// Proof retains a sampled commit identity. Copies remain tied to that cut even
// when subsequent commits occur (including late acknowledgements of no-ops).
type Proof struct {
	Sequence uint64
	wal.Position
	path     string
	identity os.FileInfo
}

// Sample must run immediately after every successful COMMIT, under the caller's
// writer gate and reader pin. No-op and rolled-back work return the previous cut
// only after revalidating it. Missing commit events or missing WAL bytes fail
// closed; the last parseable commit is never substituted for the observed bound.
func (o *Observer) Sample(ctx context.Context) (Proof, error) {
	return o.sample(ctx, o.conn, false)
}

// SampleLatest permits multiple commits before sampling and a reborrowed pool
// connection, but requires the SAME physical SQLite connection that was enabled.
// The native random identity is not a pointer and changes on connection reopen.
// A reader pin must span the whole group; all writes must use this connection,
// and the caller must exclude writers/checkpoints from the final COMMIT through
// sampling. This proves the latest cumulative prefix, not each intermediate cut.
func (o *Observer) SampleLatest(ctx context.Context, conn *sql.Conn) (Proof, error) {
	return o.sample(ctx, conn, true)
}

// Unchanged reports whether the hook still identifies the previously proved
// cut. It is only a scheduling hint: it never authorizes a ticket or rotation.
func (o *Observer) Unchanged(ctx context.Context, conn *sql.Conn, cut wal.Position) (bool, error) {
	sequence, frames, err := o.hookState(ctx, conn)
	if err != nil {
		return false, err
	}
	if o.last == nil {
		return !cut.Valid && sequence == 0 && frames == 0, nil
	}
	return sequence == o.last.Sequence && frames == o.last.Frames && cut == o.last.Position, nil
}

func (o *Observer) hookState(ctx context.Context, conn *sql.Conn) (sequence, frames uint64, err error) {
	var identity []byte
	if err = conn.QueryRowContext(ctx, "SELECT _cf_commitproof(1), _cf_commitproof(2), _cf_commitproof(3)").Scan(&sequence, &frames, &identity); err != nil {
		return 0, 0, err
	}
	if !bytes.Equal(identity, o.identity) {
		return 0, 0, errors.New("commitproof: physical SQLite connection changed")
	}
	return sequence, frames, nil
}

func (o *Observer) sample(ctx context.Context, conn *sql.Conn, latest bool) (Proof, error) {
	sequence, frames, err := o.hookState(ctx, conn)
	if err != nil {
		return Proof{}, err
	}
	if sequence == 0 && frames == 0 && o.last == nil {
		return Proof{}, ErrNoCommit
	}
	if o.last != nil && sequence == o.last.Sequence {
		if err := o.last.Validate(); err != nil {
			return Proof{}, err
		}
		return *o.last, nil
	}
	expected := uint64(1)
	if o.last != nil {
		expected = o.last.Sequence + 1
	}
	if sequence < expected || (!latest && sequence != expected) || frames == 0 {
		return Proof{}, errors.New("commitproof: missing or unsampled commit event")
	}
	if o.last != nil {
		if frames <= o.last.Frames {
			return Proof{}, errors.New("commitproof: pinned WAL did not advance")
		}
		if err := o.last.Validate(); err != nil {
			return Proof{}, err
		}
	}
	p, err := readPrefix(o.path, frames)
	if err != nil {
		return Proof{}, err
	}
	if o.last != nil && (!os.SameFile(o.last.identity, p.identity) || p.Salt1 != o.last.Salt1 || p.Salt2 != o.last.Salt2 || p.PageSize != o.last.PageSize) {
		return Proof{}, errors.New("commitproof: pinned WAL generation changed")
	}
	p.Sequence = sequence
	o.last = &p
	return p, nil
}

// Validate ignores bytes AFTER the authoritative bound (rollback spills may
// live there), but checks every byte up to that bound and the WAL inode/salt.
// A reader pin and writer exclusion are also required during validation.
func (p Proof) Validate() error {
	if !p.Valid || p.identity == nil {
		return errors.New("commitproof: invalid proof")
	}
	got, err := readPrefix(p.path, p.Frames)
	if err != nil {
		return err
	}
	if !os.SameFile(p.identity, got.identity) || got.Position != p.Position {
		return errors.New("commitproof: WAL identity or committed prefix changed")
	}
	return nil
}

func checksum(b []byte, a, c uint32, order binary.ByteOrder) (uint32, uint32) {
	for len(b) >= 8 {
		a += order.Uint32(b[:4]) + c
		c += order.Uint32(b[4:8]) + a
		b = b[8:]
	}
	return a, c
}

func readPrefix(path string, frames uint64) (Proof, error) {
	f, err := os.Open(path)
	if err != nil {
		return Proof{}, err
	}
	defer f.Close()
	id, err := f.Stat()
	if err != nil {
		return Proof{}, err
	}
	h := make([]byte, 32)
	if _, err := io.ReadFull(f, h); err != nil {
		return Proof{}, err
	}
	be := binary.BigEndian
	magic, size := be.Uint32(h[:4]), be.Uint32(h[8:12])
	if (magic != 0x377f0682 && magic != 0x377f0683) || be.Uint32(h[4:8]) != 3007000 || size < 512 || size > 65536 || size&(size-1) != 0 {
		return Proof{}, errors.New("commitproof: invalid WAL header")
	}
	var order binary.ByteOrder = binary.LittleEndian
	if magic&1 != 0 {
		order = binary.BigEndian
	}
	a, b := checksum(h[:24], 0, 0, order)
	if a != be.Uint32(h[24:28]) || b != be.Uint32(h[28:32]) {
		return Proof{}, wal.ErrChecksum
	}
	if frames == 0 || id.Size() < 32 || frames > uint64((id.Size()-32)/int64(size+24)) {
		return Proof{}, io.ErrUnexpectedEOF
	}
	p := Proof{path: path, identity: id, Position: wal.Position{Valid: true, Salt1: be.Uint32(h[16:20]), Salt2: be.Uint32(h[20:24]), PageSize: size, Frames: frames}}
	frame := make([]byte, int(size)+24)
	for i := uint64(0); i < frames; i++ {
		if _, err := io.ReadFull(f, frame); err != nil {
			return Proof{}, err
		}
		if be.Uint32(frame[:4]) == 0 || be.Uint32(frame[8:12]) != p.Salt1 || be.Uint32(frame[12:16]) != p.Salt2 {
			return Proof{}, errors.New("commitproof: invalid frame identity")
		}
		a, b = checksum(frame[:8], a, b, order)
		a, b = checksum(frame[24:], a, b, order)
		if a != be.Uint32(frame[16:20]) || b != be.Uint32(frame[20:24]) {
			return Proof{}, fmt.Errorf("%w: frame %d", wal.ErrChecksum, i+1)
		}
		p.Commit = be.Uint32(frame[4:8])
	}
	if p.Commit == 0 {
		return Proof{}, errors.New("commitproof: observed bound is not a commit frame")
	}
	p.Checksum1, p.Checksum2 = a, b
	return p, nil
}
