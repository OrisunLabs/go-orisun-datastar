// Package appdb owns the application's SQLite file: accounts, sessions, keys,
// read models and checkpoints. Events live in Orisun's own files.
package appdb

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite"

	"github.com/OrisunLabs/go-orisun-datastar/migrations"
)

// Open serializes writers before authority reads. Every pooled connection has
// foreign keys and a bounded busy timeout; WAL allows readers during writes.
func Open(ctx context.Context, filename string) (*sql.DB, error) {
	filename, err := filepath.Abs(filename)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dataSource(filename, url.Values{
		"_pragma": {"foreign_keys(1)", "busy_timeout(5000)", "journal_mode(WAL)"}, "_txlock": {"immediate"}, "_time_format": {"sqlite"},
	}))
	if err != nil {
		return nil, err
	}
	// No limit on open connections: a transaction waiting for the write lock keeps
	// its connection, and the holder of the lock may need another one to finish.
	db.SetMaxIdleConns(8)
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func dataSource(filename string, options url.Values) string {
	source := url.URL{Scheme: "file", Path: filename, RawQuery: options.Encode()}
	return source.String()
}

// Migrate applies each file in migrations/ once, in name order, and records it
// in schema_migration. A file and its record commit together, so a failed
// migration leaves nothing behind and runs again on the next start. Editing a
// recorded file has no effect on databases that already ran it.
func Migrate(ctx context.Context, db *sql.DB) error {
	return MigrateFrom(ctx, db, migrations.Files)
}

// MigrateFrom is Migrate for the files in the given file system. Transactions
// take the write lock at once, so instances starting together take turns.
func MigrateFrom(ctx context.Context, db *sql.DB, files fs.FS) error {
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migration (
			filename TEXT PRIMARY KEY,
			applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`); err != nil {
		return fmt.Errorf("create schema migration ledger: %w", err)
	}
	names, err := fs.Glob(files, "*.sql") // Sorted by name.
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := migrateFile(ctx, db, files, name); err != nil {
			return fmt.Errorf("run migration %s: %w", name, err)
		}
	}
	return nil
}

func migrateFile(ctx context.Context, db *sql.DB, files fs.FS, name string) error {
	statements, err := fs.ReadFile(files, name)
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var applied bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migration WHERE filename = ?)`, name).Scan(&applied); err != nil || applied {
		return err
	}
	if _, err := tx.ExecContext(ctx, string(statements)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migration (filename) VALUES (?)`, name); err != nil {
		return err
	}
	return tx.Commit()
}
