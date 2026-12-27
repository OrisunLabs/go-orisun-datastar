package appdb_test

import (
	"database/sql"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/OrisunLabs/go-orisun-datastar/internal/appdb"
	"github.com/OrisunLabs/go-orisun-datastar/internal/dbsql"
	"github.com/OrisunLabs/go-orisun-datastar/migrations"
)

func empty(t *testing.T) *sql.DB {
	t.Helper()
	db, err := appdb.Open(t.Context(), filepath.Join(t.TempDir(), "app.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func scan[T any](t *testing.T, db *sql.DB, query string) (value T) {
	t.Helper()
	if err := db.QueryRowContext(t.Context(), query).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestMigrateRecordsProjectMigrationsOnce(t *testing.T) {
	db := empty(t)
	for range 2 {
		if err := appdb.Migrate(t.Context(), db); err != nil {
			t.Fatal(err)
		}
	}
	names, err := fs.Glob(migrations.Files, "*.sql")
	if err != nil {
		t.Fatal(err)
	}
	if got := scan[int](t, db, "SELECT count(*) FROM schema_migration"); got != len(names) {
		t.Fatalf("recorded %d migrations, want %d", got, len(names))
	}
}

// Databases from before schema_migration ran only 001_init.sql, on every start.
func TestMigrateCarriesEvidenceFromDatabaseWithoutLedger(t *testing.T) {
	db := empty(t)
	schema, err := migrations.Files.ReadFile("001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), string(schema)+`;
		INSERT INTO projector_checkpoint(id,name,commit_position,prepare_position) VALUES('c','projection',42,41);
		INSERT INTO todo_items(todo_id,user_id,title,last_event_commit_position,last_event_prepare_position,created_at,updated_at,event_positions)
		VALUES('todo','user','Title',12,11,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'{"10/9":{"eventType":"TodoCreated","position":{}},"12/11":{"eventType":"TodoRenamed","position":{}}}'),
		      ('bare','user','No evidence',1,1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'{}');
		INSERT INTO profile_stats(user_id,last_event_commit_position,last_event_prepare_position,event_positions)
		VALUES('user',8,7,'{"8/7":{"eventType":"UserRegistered","position":{}}}');
		INSERT INTO auth_user(id,user_registered_id,name,email,event_positions)
		VALUES('user','user','Name','user@example.com','{"8/7":{"eventType":"UserRegistered","position":{}}}');
		INSERT INTO auth_session(id,token,user_id,expires_at) VALUES('session','token','user',CURRENT_TIMESTAMP);
		INSERT INTO auth_erased_users(user_id,event_positions)
		VALUES('erased','{"9223372036854775807/3":{"eventType":"PasswordChanged","position":{}}}')`); err != nil {
		t.Fatal(err)
	}
	if err := appdb.Migrate(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if scan[int](t, db, "SELECT count(*) FROM todo_items") != 2 || scan[int](t, db, "SELECT count(*) FROM auth_session") != 1 {
		t.Fatal("adopting the ledger lost existing rows")
	}
	// The checkpoint waits for startup to name its boundary. Without this its
	// handler would start over.
	queries := dbsql.New(db)
	if assigned, err := queries.AssignCheckpointsWithoutBoundary(t.Context(), "app"); err != nil || assigned != 1 {
		t.Fatalf("assigned %d checkpoints, error = %v, want 1", assigned, err)
	}
	if assigned, err := queries.AssignCheckpointsWithoutBoundary(t.Context(), "other"); err != nil || assigned != 0 {
		t.Fatalf("a second boundary took %d checkpoints, error = %v", assigned, err)
	}
	if row, err := queries.GetEventHandlerCheckpoint(t.Context(), dbsql.GetEventHandlerCheckpointParams{Boundary: "app", Name: "projection"}); err != nil || row.CommitPosition != 42 || row.PreparePosition != 41 {
		t.Fatalf("checkpoint = %+v, error = %v, want 42/41", row, err)
	}
	for table, want := range map[string]string{
		"todo_event_positions":    "todo 10/9 TodoCreated, todo 12/11 TodoRenamed",
		"profile_event_positions": "user 8/7 UserRegistered",
		"auth_event_positions":    "user 8/7 UserRegistered, erased 9223372036854775807/3 PasswordChanged",
	} {
		got := scan[string](t, db, "SELECT group_concat(fact, ', ') FROM (SELECT row_key||' '||commit_position||'/'||prepare_position||' '||event_type AS fact FROM "+table+" ORDER BY commit_position)")
		if got != want {
			t.Errorf("%s = %q, want %q", table, got, want)
		}
	}
}

func TestMigrateRollsBackAndRetriesFailedMigration(t *testing.T) {
	db := empty(t)
	files := fstest.MapFS{
		"001.sql": {Data: []byte("CREATE TABLE first (id INT)")},
		"002.sql": {Data: []byte("CREATE TABLE second (id INT); SELECT missing_function()")},
	}
	if err := appdb.MigrateFrom(t.Context(), db, files); err == nil || !strings.Contains(err.Error(), "002.sql") {
		t.Fatalf("error = %v, want failure naming 002.sql", err)
	}
	if scan[int](t, db, "SELECT count(*) FROM schema_migration") != 1 {
		t.Fatal("failed migration was recorded")
	}
	files["002.sql"] = &fstest.MapFile{Data: []byte("CREATE TABLE second (id INT)")}
	if err := appdb.MigrateFrom(t.Context(), db, files); err != nil {
		t.Fatalf("retry after rollback: %v", err)
	}
}

func TestConcurrentMigrateAppliesEachMigrationOnce(t *testing.T) {
	db := empty(t)
	files := fstest.MapFS{"001.sql": {Data: []byte("CREATE TABLE only_once (id INT); INSERT INTO only_once VALUES (1)")}}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := appdb.MigrateFrom(t.Context(), db, files); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := scan[int](t, db, "SELECT count(*) FROM only_once"); got != 1 {
		t.Fatalf("migration ran %d times", got)
	}
}
