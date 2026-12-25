package postgres_test

import (
	"errors"
	"fmt"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres/postgrestest"
)

var resetMigrations = fstest.MapFS{"001_things.sql": {Data: []byte("CREATE TABLE things (id INT)")}}

func resetDatabase(t *testing.T, statements string) *pgxpool.Pool {
	t.Helper()
	config, err := pgxpool.ParseConfig("")
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig = postgrestest.Database(t)
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(t.Context(), statements); err != nil {
		t.Fatal(err)
	}
	return pool
}

func tables(t *testing.T, pool *pgxpool.Pool) (count int) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema')").Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestResetDeletesOwnSchemasOnly(t *testing.T) {
	pool := resetDatabase(t, "CREATE SCHEMA admin; CREATE TABLE admin.events (id INT); CREATE SCHEMA other; CREATE TABLE other.keep (id INT)")
	if err := postgres.MigrateFrom(t.Context(), pool, resetMigrations); err != nil {
		t.Fatal(err)
	}
	for range 2 { // The second run starts from an empty database.
		if err := postgres.Reset(t.Context(), pool, resetMigrations); err != nil {
			t.Fatal(err)
		}
		if got := tables(t, pool); got != 1 {
			t.Fatalf("%d tables left, want only other.keep", got)
		}
	}
	if err := postgres.MigrateFrom(t.Context(), pool, resetMigrations); err != nil {
		t.Fatalf("migrate after reset: %v", err)
	}
}

func TestResetRefusesDatabasesOfOtherApplications(t *testing.T) {
	const ledger = "CREATE TABLE schema_migration (filename TEXT PRIMARY KEY, applied_at TIMESTAMPTZ DEFAULT now()); CREATE TABLE things (id INT);"
	for name, statements := range map[string]string{
		"no ledger":         "CREATE TABLE things (id INT)",
		"empty ledger":      ledger,
		"unknown migration": ledger + "INSERT INTO schema_migration (filename) VALUES ('001_things.sql'), ('002_ledgers.sql')",
	} {
		t.Run(name, func(t *testing.T) {
			pool := resetDatabase(t, statements)
			before := tables(t, pool)
			if err := postgres.Reset(t.Context(), pool, resetMigrations); err == nil {
				t.Fatal("reset accepted")
			}
			if tables(t, pool) != before {
				t.Fatal("refusal deleted tables")
			}
		})
	}
	pool := resetDatabase(t, "SELECT 1")
	if err := postgres.Reset(t.Context(), pool, fstest.MapFS{}); err == nil {
		t.Fatal("reset without migrations to rebuild with")
	}
}

func TestApplicationLockIsSharedByRunsAndExclusiveForReset(t *testing.T) {
	config := postgrestest.Database(t)
	url := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable", config.User, config.Password, config.Host, config.Port, config.Database)
	hold := func(exclusive bool) (func(), error) {
		return postgres.HoldApplicationLock(t.Context(), url, exclusive)
	}
	first, err := hold(false)
	if err != nil {
		t.Fatal(err)
	}
	second, err := hold(false)
	if err != nil {
		t.Fatalf("two runs: %v", err)
	}
	first()
	if _, err := hold(true); !errors.Is(err, postgres.ErrInUse) {
		t.Fatalf("reset during a run: %v", err)
	}
	second()
	reset, err := hold(true)
	if err != nil {
		t.Fatalf("reset after runs ended: %v", err)
	}
	defer reset()
	if _, err := hold(false); !errors.Is(err, postgres.ErrInUse) {
		t.Fatalf("run during a reset: %v", err)
	}
}
