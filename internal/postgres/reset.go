package postgres

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrInUse means another process holds the application lock in a way that
// excludes this one.
var ErrInUse = errors.New("the database is in use by another run of this application")

const applicationLock = `hashtextextended('go_orisun_datastar_application', 0)`

// HoldApplicationLock marks the database as used until release is called or the
// process ends. Runs share the lock; a reset takes it exclusively, so neither
// starts while the other is active. It fails at once instead of waiting.
//
// The lock belongs to its own session, so do not use it through a connection
// pooler that shares sessions.
func HoldApplicationLock(ctx context.Context, databaseURL string, exclusive bool) (release func(), err error) {
	connection, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	release = func() { _ = connection.Close(context.Background()) }
	try := "pg_try_advisory_lock_shared"
	if exclusive {
		try = "pg_try_advisory_lock"
	}
	var held bool
	if err := connection.QueryRow(ctx, "SELECT "+try+"("+applicationLock+")").Scan(&held); err != nil {
		release()
		return nil, err
	}
	if !held {
		release()
		return nil, ErrInUse
	}
	return release, nil
}

// RequireLocalDatabase accepts connection settings only when every server they
// may reach is on this machine.
func RequireLocalDatabase(databaseURL string) (*pgx.ConnConfig, error) {
	config, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	hosts := []string{config.Host}
	for _, fallback := range config.Fallbacks {
		hosts = append(hosts, fallback.Host)
	}
	for _, host := range hosts {
		if !IsLocalHost(host) {
			return nil, fmt.Errorf("database host %q is not on this machine", host)
		}
	}
	return config, nil
}

// IsLocalHost reports whether host is a loopback name or address, or a socket
// directory.
func IsLocalHost(host string) bool {
	if host == "localhost" || strings.HasPrefix(host, "/") {
		return true
	}
	address, err := netip.ParseAddr(host)
	return err == nil && address.IsLoopback()
}

// Reset deletes everything in the public and admin schemas: read models,
// accounts, sessions, encryption keys, checkpoints and Orisun's events. Other
// schemas stay. It refuses a database that this application did not create.
// Hold the application lock exclusively and run Migrate afterwards.
func Reset(ctx context.Context, db *pgxpool.Pool, migrations fs.FS) error {
	known, err := fs.Glob(migrations, "*.sql")
	if err != nil {
		return err
	}
	if len(known) == 0 {
		return errors.New("no migrations found to rebuild the database with")
	}
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if err := requireOwnDatabase(ctx, tx, known); err != nil {
			return err
		}
		// Fail rather than hang behind a forgotten transaction in another client.
		_, err := tx.Exec(ctx, `
			SET LOCAL lock_timeout = '5s';
			DROP SCHEMA IF EXISTS admin CASCADE;
			DROP SCHEMA IF EXISTS public CASCADE;
			CREATE SCHEMA public;
			GRANT USAGE ON SCHEMA public TO PUBLIC`)
		return err
	})
}

func requireOwnDatabase(ctx context.Context, tx pgx.Tx, known []string) error {
	var name string
	var tables int
	var ledger bool
	if err := tx.QueryRow(ctx, `
		SELECT current_database(),
		       (SELECT count(*) FROM pg_catalog.pg_tables WHERE schemaname IN ('public', 'admin')),
		       to_regclass('public.schema_migration') IS NOT NULL`).Scan(&name, &tables, &ledger); err != nil {
		return err
	}
	if slices.Contains([]string{"postgres", "template0", "template1"}, name) {
		return fmt.Errorf("refusing to reset system database %q", name)
	}
	if !ledger {
		if tables == 0 {
			return nil
		}
		return fmt.Errorf("refusing to reset database %q: it has tables but no migration ledger from this application", name)
	}
	rows, err := tx.Query(ctx, `SELECT filename FROM public.schema_migration ORDER BY filename`)
	if err != nil {
		return err
	}
	applied, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	if len(applied) == 0 && tables > 1 {
		return fmt.Errorf("refusing to reset database %q: its migration ledger is empty", name)
	}
	for _, filename := range applied {
		if !slices.Contains(known, filename) {
			return fmt.Errorf("refusing to reset database %q: it ran migration %s, which this checkout does not have", name, filename)
		}
	}
	return nil
}
