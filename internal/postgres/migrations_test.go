package postgres_test

import (
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OrisunLabs/go-orisun-datastar/internal/dbsql"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres/postgrestest"
)

func countRows(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestMigrateRecordsProjectMigrationsOnce(t *testing.T) {
	pool := postgrestest.Empty(t)
	files := os.DirFS("../../migrations")
	for range 2 {
		if err := postgres.MigrateFrom(t.Context(), pool, files); err != nil {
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

// beforeLedger holds the files that existed before schema_migration. Databases
// from that time have this schema, and only these files ever run twice.
func beforeLedger(t *testing.T) fstest.MapFS {
	t.Helper()
	files := fstest.MapFS{}
	for _, name := range []string{"001_init.sql", "002_auth_projection.sql", "003_profile_projection.sql", "004_auth_owned_profile.sql", "005_auth_erased_users.sql"} {
		data, err := os.ReadFile("../../migrations/" + name)
		if err != nil {
			t.Fatal(err)
		}
		files[name] = &fstest.MapFile{Data: data}
	}
	return files
}

func TestMigrateCarriesEvidenceFromDatabaseWithoutLedger(t *testing.T) {
	pool := postgrestest.Empty(t)
	if err := postgres.MigrateFrom(t.Context(), pool, beforeLedger(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `DROP TABLE schema_migration;
		INSERT INTO projector_checkpoint(id,name,commit_position,prepare_position) VALUES('c','projection',42,41);
		INSERT INTO todo_items(todo_id,user_id,title,last_event_commit_position,last_event_prepare_position,created_at,updated_at,event_positions)
		VALUES('todo','user','Title',12,11,now(),now(),'{"10/9":{"eventType":"TodoCreated","position":{}},"12/11":{"eventType":"TodoRenamed","position":{}}}'),
		      ('bare','user','No evidence',1,1,now(),now(),'{}');
		INSERT INTO profile_stats(user_id,last_event_commit_position,last_event_prepare_position,event_positions)
		VALUES('user',8,7,'{"8/7":{"eventType":"UserRegistered","position":{}}}');
		INSERT INTO auth_user(id,user_registered_id,name,email,event_positions)
		VALUES('user','user','Name','user@example.com','{"8/7":{"eventType":"UserRegistered","position":{}}}');
		INSERT INTO auth_erased_users(user_id,event_positions)
		VALUES('erased','{"9223372036854775807/3":{"eventType":"PasswordChanged","position":{}}}')`); err != nil {
		t.Fatal(err)
	}
	if err := postgres.MigrateFrom(t.Context(), pool, os.DirFS("../../migrations")); err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "projector_checkpoint") != 1 || countRows(t, pool, "todo_items") != 2 {
		t.Fatal("adopting the ledger lost existing rows")
	}
	// The checkpoint waits for startup to name its boundary. Without this its
	// handler would start over.
	db := dbsql.New(pool)
	if assigned, err := db.AssignCheckpointsWithoutBoundary(t.Context(), "app"); err != nil || assigned != 1 {
		t.Fatalf("assigned %d checkpoints, error = %v, want 1", assigned, err)
	}
	if assigned, err := db.AssignCheckpointsWithoutBoundary(t.Context(), "other"); err != nil || assigned != 0 {
		t.Fatalf("a second boundary took %d checkpoints, error = %v", assigned, err)
	}
	if row, err := db.GetEventHandlerCheckpoint(t.Context(), dbsql.GetEventHandlerCheckpointParams{Boundary: "app", Name: "projection"}); err != nil || row.CommitPosition != 42 || row.PreparePosition != 41 {
		t.Fatalf("checkpoint = %+v, error = %v, want 42/41", row, err)
	}
	for table, want := range map[string]string{
		"todo_event_positions":    "todo 10/9 TodoCreated, todo 12/11 TodoRenamed",
		"profile_event_positions": "user 8/7 UserRegistered",
		"auth_event_positions":    "user 8/7 UserRegistered, erased 9223372036854775807/3 PasswordChanged",
	} {
		var got string
		if err := pool.QueryRow(t.Context(), "SELECT string_agg(row_key||' '||commit_position||'/'||prepare_position||' '||event_type, ', ' ORDER BY commit_position) FROM "+table).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s = %q, want %q", table, got, want)
		}
	}
}

func TestMigrateRollsBackAndRetriesFailedMigration(t *testing.T) {
	pool := postgrestest.Empty(t)
	files := fstest.MapFS{
		"001.sql": {Data: []byte("CREATE TABLE first (id INT)")},
		"002.sql": {Data: []byte("CREATE TABLE second (id INT); SELECT missing_function()")},
	}
	if err := postgres.MigrateFrom(t.Context(), pool, files); err == nil || !strings.Contains(err.Error(), "002.sql") {
		t.Fatalf("error = %v, want failure naming 002.sql", err)
	}
	if countRows(t, pool, "schema_migration") != 1 {
		t.Fatal("failed migration was recorded")
	}
	files["002.sql"] = &fstest.MapFile{Data: []byte("CREATE TABLE second (id INT)")}
	if err := postgres.MigrateFrom(t.Context(), pool, files); err != nil {
		t.Fatalf("retry after rollback: %v", err)
	}
}

func TestConcurrentMigrateAppliesEachMigrationOnce(t *testing.T) {
	pool := postgrestest.Empty(t)
	files := fstest.MapFS{"001.sql": {Data: []byte("CREATE TABLE only_once (id INT); INSERT INTO only_once VALUES (1)")}}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := postgres.MigrateFrom(t.Context(), pool, files); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := countRows(t, pool, "only_once"); got != 1 {
		t.Fatalf("migration ran %d times", got)
	}
}
