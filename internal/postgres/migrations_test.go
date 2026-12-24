package postgres

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

func migrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is required for PostgreSQL migration checks")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(ctx) })
	schema := pgx.Identifier{"migration_test_" + strings.ReplaceAll(uuidv7.NewString(), "-", "")}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE") })
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func countRows(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestMigrateRecordsProjectMigrationsOnce(t *testing.T) {
	pool := migrationPool(t)
	files := os.DirFS("../../migrations")
	for range 2 {
		if err := migrate(t.Context(), pool, files); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir("../../migrations")
	if err != nil {
		t.Fatal(err)
	}
	if got := countRows(t, pool, "schema_migration"); got != len(entries) {
		t.Fatalf("recorded %d migrations, want %d", got, len(entries))
	}
}

// Databases created before the ledger already hold the schema but no records.
func TestMigrateAdoptsDatabaseWithoutLedger(t *testing.T) {
	pool := migrationPool(t)
	files := os.DirFS("../../migrations")
	if err := migrate(t.Context(), pool, files); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `DROP TABLE schema_migration;
		INSERT INTO projector_checkpoint(id,name,commit_position,prepare_position) VALUES('c','projection',42,41)`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(t.Context(), pool, files); err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "projector_checkpoint") != 1 {
		t.Fatal("adopting the ledger lost existing rows")
	}
}

func TestMigrateRollsBackAndRetriesFailedMigration(t *testing.T) {
	pool := migrationPool(t)
	files := fstest.MapFS{
		"001.sql": {Data: []byte("CREATE TABLE first (id INT)")},
		"002.sql": {Data: []byte("CREATE TABLE second (id INT); SELECT missing_function()")},
	}
	if err := migrate(t.Context(), pool, files); err == nil || !strings.Contains(err.Error(), "002.sql") {
		t.Fatalf("error = %v, want failure naming 002.sql", err)
	}
	if countRows(t, pool, "schema_migration") != 1 {
		t.Fatal("failed migration was recorded")
	}
	files["002.sql"] = &fstest.MapFile{Data: []byte("CREATE TABLE second (id INT)")}
	if err := migrate(t.Context(), pool, files); err != nil {
		t.Fatalf("retry after rollback: %v", err)
	}
}

func TestConcurrentMigrateAppliesEachMigrationOnce(t *testing.T) {
	pool := migrationPool(t)
	files := fstest.MapFS{"001.sql": {Data: []byte("CREATE TABLE only_once (id INT); INSERT INTO only_once VALUES (1)")}}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := migrate(t.Context(), pool, files); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := countRows(t, pool, "only_once"); got != 1 {
		t.Fatalf("migration ran %d times", got)
	}
}
