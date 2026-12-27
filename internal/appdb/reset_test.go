package appdb_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	"github.com/OrisunLabs/go-orisun-datastar/internal/appdb"
)

var resetMigrations = fstest.MapFS{"001_things.sql": {Data: []byte("CREATE TABLE things (id INT)")}}

// resetFixture returns an application database holding what statements create,
// and an event folder with the named files.
func resetFixture(t *testing.T, migrate bool, statements string, events ...string) (database, eventDir string) {
	t.Helper()
	database, eventDir = filepath.Join(t.TempDir(), "app.sqlite"), t.TempDir()
	db, err := appdb.Open(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if migrate {
		if err := appdb.MigrateFrom(t.Context(), db, resetMigrations); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.ExecContext(t.Context(), statements); err != nil {
		t.Fatal(err)
	}
	for _, name := range events {
		if err := os.WriteFile(filepath.Join(eventDir, name), []byte("events"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return database, eventDir
}

func files(t *testing.T, dirs ...string) (count int) {
	t.Helper()
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		count += len(entries)
	}
	return count
}

func TestResetDeletesDatabaseAndEvents(t *testing.T) {
	database, eventDir := resetFixture(t, true, "INSERT INTO things VALUES (1)", "orisun_admin.db", "app.db", "app.db-wal", "app.db-shm", "app_metadata.db")
	keep := filepath.Join(filepath.Dir(database), "other.sqlite")
	if err := os.WriteFile(keep, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for range 2 { // The second run finds nothing to delete.
		if err := appdb.Reset(t.Context(), database, eventDir, resetMigrations); err != nil {
			t.Fatal(err)
		}
		if got := files(t, filepath.Dir(database), eventDir); got != 1 {
			t.Fatalf("%d files left, want only other.sqlite", got)
		}
	}
	if err := appdb.Reset(t.Context(), database, filepath.Join(eventDir, "missing"), resetMigrations); err != nil {
		t.Fatalf("reset before the first start: %v", err)
	}
}

func TestResetRefusesFilesOfOtherApplications(t *testing.T) {
	const ledger = "CREATE TABLE schema_migration (filename TEXT PRIMARY KEY); CREATE TABLE things (id INT);"
	for name, fixture := range map[string]struct {
		migrate    bool
		statements string
		events     []string
	}{
		"no ledger":          {false, "CREATE TABLE things (id INT)", []string{"orisun_admin.db"}},
		"empty ledger":       {false, ledger, []string{"orisun_admin.db"}},
		"unknown migration":  {false, ledger + "INSERT INTO schema_migration VALUES ('001_things.sql'), ('002_ledgers.sql')", nil},
		"other event folder": {true, "SELECT 1", []string{"orisun_admin.db", "notes.txt"}},
		"other databases":    {true, "SELECT 1", []string{"photos.db"}},
	} {
		t.Run(name, func(t *testing.T) {
			database, eventDir := resetFixture(t, fixture.migrate, fixture.statements, fixture.events...)
			if err := appdb.Reset(t.Context(), database, eventDir, resetMigrations); err == nil {
				t.Fatal("reset accepted")
			}
			if _, err := os.Stat(database); err != nil || files(t, eventDir) != len(fixture.events) {
				t.Fatalf("refusal deleted files: %v", err)
			}
		})
	}
	t.Run("not a database", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "notes.txt")
		if err := os.WriteFile(path, []byte("these are my notes, not a database file"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := appdb.Reset(t.Context(), path, t.TempDir(), resetMigrations); err == nil {
			t.Fatal("reset accepted")
		}
	})
	database, eventDir := resetFixture(t, true, "SELECT 1")
	if err := appdb.Reset(t.Context(), database, eventDir, fstest.MapFS{}); err == nil {
		t.Fatal("reset without migrations to rebuild with")
	}
}

func TestApplicationLockIsSharedByRunsAndExclusiveForReset(t *testing.T) {
	dir := t.TempDir()
	hold := func(database, events string, exclusive bool) (func(), error) {
		return appdb.HoldApplicationLock(t.Context(), filepath.Join(dir, database), filepath.Join(dir, events)+"/", exclusive)
	}
	first, err := hold("app.sqlite", "events", false)
	if err != nil {
		t.Fatal(err)
	}
	second, err := hold("app.sqlite", "events", false)
	if err != nil {
		t.Fatalf("two runs: %v", err)
	}
	first()
	if _, err := hold("app.sqlite", "events", true); !errors.Is(err, appdb.ErrInUse) {
		t.Fatalf("reset during a run: %v", err)
	}
	if _, err := hold("other.sqlite", "events", true); !errors.Is(err, appdb.ErrInUse) {
		t.Fatalf("reset of events that a run uses: %v", err)
	}
	second()
	reset, err := hold("app.sqlite", "events", true)
	if err != nil {
		t.Fatalf("reset after runs ended: %v", err)
	}
	defer reset()
	if _, err := hold("app.sqlite", "events", false); !errors.Is(err, appdb.ErrInUse) {
		t.Fatalf("run during a reset: %v", err)
	}
}
