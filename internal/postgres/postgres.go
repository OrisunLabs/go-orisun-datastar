package postgres

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"sort"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Open connects the application pool. POSTGRES_MAX_CONNS, when set, sizes it:
// projections hold a transaction per batch, so an application with many of them
// can need more than the pgx default of max(4, CPUs).
func Open(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	if v := os.Getenv("POSTGRES_MAX_CONNS"); v != "" {
		n, err := strconv.ParseInt(v, 10, 32)
		if err != nil || n < 1 {
			return nil, fmt.Errorf("POSTGRES_MAX_CONNS must be a positive integer, got %q", v)
		}
		cfg.MaxConns = int32(n)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// Migrate applies each file in migrations/ once, in name order, and records it
// in schema_migration. A file and its record commit together, so a failed
// migration leaves nothing behind and runs again on the next start. Editing a
// recorded file has no effect on databases that already ran it.
func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return MigrateFrom(ctx, db, os.DirFS("migrations"))
}

// MigrateFrom is Migrate for the files in the given file system.
func MigrateFrom(ctx context.Context, db *pgxpool.Pool, migrations fs.FS) error {
	if err := withMigrationLock(ctx, db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE IF NOT EXISTS schema_migration (
				filename TEXT PRIMARY KEY,
				applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
			)`)
		return err
	}); err != nil {
		return fmt.Errorf("create schema migration ledger: %w", err)
	}
	entries, err := fs.Glob(migrations, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(entries)
	for _, entry := range entries {
		sql, err := fs.ReadFile(migrations, entry)
		if err != nil {
			return err
		}
		if err := withMigrationLock(ctx, db, func(tx pgx.Tx) error {
			var applied bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migration WHERE filename = $1)`, entry).Scan(&applied); err != nil || applied {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO schema_migration (filename) VALUES ($1)`, entry)
			return err
		}); err != nil {
			return fmt.Errorf("run migration %s: %w", entry, err)
		}
	}
	return nil
}

// withMigrationLock serializes instances that start against one database.
func withMigrationLock(ctx context.Context, db *pgxpool.Pool, run func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('go_orisun_datastar_schema_migrations'))`); err != nil {
			return err
		}
		return run(tx)
	})
}
