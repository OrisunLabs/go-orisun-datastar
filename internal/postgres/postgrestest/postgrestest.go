// Package postgrestest gives tests an isolated, fully migrated PostgreSQL schema.
package postgrestest

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

// New returns a pool bound to a new schema holding every project migration, and
// drops that schema when the test ends. It skips the test when
// TEST_DATABASE_URL is unset.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool := Empty(t)
	_, file, _, _ := runtime.Caller(0)
	migrations := os.DirFS(filepath.Join(filepath.Dir(file), "..", "..", "..", "migrations"))
	if err := postgres.MigrateFrom(t.Context(), pool, migrations); err != nil {
		t.Fatal(err)
	}
	return pool
}

// Empty is New without any migration applied.
func Empty(t testing.TB) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is required for PostgreSQL checks")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(ctx) })
	name := "test_" + strings.ReplaceAll(uuidv7.NewString(), "-", "")
	schema := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 4
	config.ConnConfig.RuntimeParams["search_path"] = name
	config.ConnConfig.RuntimeParams["statement_timeout"] = "5000"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Database returns the connection settings of a new, empty database, and drops
// it when the test ends. Use it for Orisun itself, whose tables have fixed
// schemas; everything else fits in the cheaper New. The role in
// TEST_DATABASE_URL must be allowed to create databases.
func Database(t testing.TB) *pgx.ConnConfig {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is required for PostgreSQL checks")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(ctx) })
	name := "test_" + strings.ReplaceAll(uuidv7.NewString(), "-", "")
	database := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(ctx, "DROP DATABASE "+database+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	config := admin.Config().Copy()
	config.Database = name
	if config.Password == "" {
		// Orisun needs one; a server that trusts local clients ignores it.
		config.Password = "unused"
	}
	return config
}
