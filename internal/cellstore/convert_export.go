package cellstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
)

// ConvertExport converts a standalone OFFLINE legacy export into a NEW file.
// It never opens the source with SQLite and never replaces the destination.
// This is not a live Cell migration: publication occurs only after the private
// image is complete. Format 2 carries no SQL transaction watermark or legacy
// B+1 receipt: the new target's LTX baseline is assigned by import/capture.
func ConvertExport(ctx context.Context, source, target, class string, extensions ...OfflineMigrationExtension) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsAbs(source) || !filepath.IsAbs(target) {
		return errors.New("cellstore: conversion requires absolute source and destination paths")
	}
	checkSidecars := func(path string) error {
		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			if _, err := os.Lstat(path + suffix); !os.IsNotExist(err) {
				return fmt.Errorf("cellstore: conversion requires standalone file, sidecar %s: %w", path+suffix, errors.Join(err, os.ErrExist))
			}
		}
		return nil
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		return fmt.Errorf("cellstore: conversion destination must not exist: %w", errors.Join(err, os.ErrExist))
	}
	if err := checkSidecars(target); err != nil {
		return err
	}
	before, err := os.Lstat(source)
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() {
		return errors.New("cellstore: conversion source must be a regular non-symlink file")
	}
	if err := checkSidecars(source); err != nil {
		return err
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	opened, err := in.Stat()
	if err != nil || !os.SameFile(before, opened) {
		return errors.New("cellstore: conversion source changed during open")
	}
	dir, err := os.MkdirTemp(filepath.Dir(target), ".cellhive-convert-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	stage := filepath.Join(dir, "image.sqlite")
	out, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	n, copyErr := io.Copy(out, in)
	err = errors.Join(copyErr, out.Close(), ctx.Err())
	if err != nil {
		return err
	}
	after, err := os.Stat(source)
	if err != nil || !os.SameFile(opened, after) || n != before.Size() || after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) {
		return errors.New("cellstore: conversion source changed; export it offline first")
	}
	if err := checkSidecars(source); err != nil {
		return err
	}
	u := url.URL{Scheme: "file", Path: stage}
	db, err := sql.Open(D1DriverName, u.String()+"?mode=rw&_journal_mode=WAL&_foreign_keys=on&_synchronous=FULL")
	if err != nil {
		return err
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var integrity, baselineText string
	if err := conn.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
		return fmt.Errorf("cellstore: invalid exported SQLite: %s: %w", integrity, errors.Join(err, errors.New("integrity check failed")))
	}
	if err := conn.QueryRowContext(ctx, `SELECT v FROM cell_meta WHERE k='txid'`).Scan(&baselineText); err != nil {
		return fmt.Errorf("cellstore: expected a legacy export: %w", err)
	}
	baseline, err := strconv.ParseUint(baselineText, 10, 64)
	if err != nil {
		return err
	}
	if _, err := offlineSchemaOperation(ctx, conn, class, baseline, false, true, extensions...); err != nil {
		return err
	}
	if err := conn.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
		return fmt.Errorf("cellstore: invalid converted SQLite: %s: %w", integrity, errors.Join(err, errors.New("integrity check failed")))
	}
	var busy, log, checkpointed int
	if err := conn.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &log, &checkpointed); err != nil || busy != 0 {
		return fmt.Errorf("cellstore: conversion checkpoint busy=%d: %w", busy, errors.Join(err, errors.New("checkpoint incomplete")))
	}
	var mode string
	if err := conn.QueryRowContext(ctx, `PRAGMA journal_mode=DELETE`).Scan(&mode); err != nil || mode != "delete" {
		return errors.Join(err, errors.New("cellstore: converted export is not standalone"))
	}
	if err := errors.Join(conn.Close(), db.Close()); err != nil {
		return err
	}
	f, err := os.OpenFile(stage, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close(), ctx.Err()); err != nil {
		return err
	}
	if err := checkSidecars(target); err != nil {
		return err
	}
	if err := os.Link(stage, target); err != nil {
		return fmt.Errorf("cellstore: publish converted export without replacement: %w", err)
	}
	parent, err := os.Open(filepath.Dir(target))
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}
