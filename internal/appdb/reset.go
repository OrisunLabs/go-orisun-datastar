package appdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// ErrInUse means another process holds the application lock in a way that
// excludes this one.
var ErrInUse = errors.New("the database is in use by another run of this application")

// HoldApplicationLock marks the database file and the event folder as used until
// release is called or the process ends. Runs share the lock; a reset takes it
// exclusively, so neither starts while the other is active. It fails at once
// instead of waiting.
//
// The lock is a transaction held open on an empty SQLite file next to each of
// them, which works the same on every platform and disappears with the process.
func HoldApplicationLock(ctx context.Context, database, eventDir string, exclusive bool) (release func(), err error) {
	var held []*sql.DB
	release = func() {
		for _, lock := range held {
			_ = lock.Close()
		}
	}
	for _, path := range []string{database, eventDir} {
		lock, err := lockFile(ctx, filepath.Clean(path)+".lock", exclusive)
		if err != nil {
			release()
			return nil, err
		}
		held = append(held, lock)
	}
	return release, nil
}

func lockFile(ctx context.Context, path string, exclusive bool) (*sql.DB, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	lock, err := sql.Open("sqlite", dataSource(path, url.Values{"_pragma": {"busy_timeout(0)"}}))
	if err != nil {
		return nil, err
	}
	lock.SetMaxOpenConns(1) // The transaction lives on this one connection.
	statements := "BEGIN; SELECT count(*) FROM sqlite_master"
	if exclusive {
		statements = "BEGIN EXCLUSIVE"
	}
	if _, err := lock.ExecContext(ctx, statements); err != nil {
		_ = lock.Close()
		if strings.Contains(err.Error(), "SQLITE_BUSY") {
			return nil, ErrInUse
		}
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return lock, nil
}

// Reset deletes the application database and Orisun's event files. It refuses
// files that this application did not create, and then deletes nothing. Hold the
// application lock exclusively, and call Open and Migrate afterwards.
func Reset(ctx context.Context, database, eventDir string, migrations fs.FS) error {
	known, err := fs.Glob(migrations, "*.sql")
	if err != nil {
		return err
	}
	if len(known) == 0 {
		return errors.New("no migrations found to rebuild the database with")
	}
	if err := requireOwnDatabase(ctx, database, known); err != nil {
		return err
	}
	events, err := eventFiles(eventDir)
	if err != nil {
		return err
	}
	// The database goes last: its ledger lets an interrupted reset run again.
	for _, path := range append(events, database+"-wal", database+"-shm", database) {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// eventFiles lists the files in Orisun's folder, which holds nothing else.
func eventFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, entry := range entries {
		name := strings.TrimSuffix(strings.TrimSuffix(entry.Name(), "-wal"), "-shm")
		if !entry.Type().IsRegular() || filepath.Ext(name) != ".db" {
			return nil, fmt.Errorf("refusing to reset event folder %q: %q is not an Orisun database", dir, entry.Name())
		}
		paths = append(paths, filepath.Join(dir, entry.Name()))
	}
	if len(paths) > 0 && !slices.Contains(paths, filepath.Join(dir, "orisun_admin.db")) {
		return nil, fmt.Errorf("refusing to reset event folder %q: it has databases, but not Orisun's orisun_admin.db", dir)
	}
	return paths, nil
}

func requireOwnDatabase(ctx context.Context, path string, known []string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("refusing to reset %q: it is not a regular file", path)
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	// Opened without WAL or any pragma, so a foreign file is only read.
	db, err := sql.Open("sqlite", dataSource(absolute, nil))
	if err != nil {
		return err
	}
	defer db.Close()
	var tables int
	var ledger bool
	if err := db.QueryRowContext(ctx, `
		SELECT count(*), EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migration')
		FROM sqlite_master WHERE type = 'table'`).Scan(&tables, &ledger); err != nil {
		return fmt.Errorf("refusing to reset %q: %w", path, err)
	}
	if !ledger {
		if tables == 0 {
			return nil
		}
		return fmt.Errorf("refusing to reset %q: it has tables but no migration ledger from this application", path)
	}
	rows, err := db.QueryContext(ctx, `SELECT filename FROM schema_migration ORDER BY filename`)
	if err != nil {
		return err
	}
	defer rows.Close()
	applied := 0
	for rows.Next() {
		var filename string
		if err := rows.Scan(&filename); err != nil {
			return err
		}
		if !slices.Contains(known, filename) {
			return fmt.Errorf("refusing to reset %q: it ran migration %s, which this checkout does not have", path, filename)
		}
		applied++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if applied == 0 && tables > 1 {
		return fmt.Errorf("refusing to reset %q: its migration ledger is empty", path)
	}
	return nil
}
