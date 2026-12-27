package main

import (
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/appdb"
	"github.com/OrisunLabs/go-orisun-datastar/internal/config"
)

func TestSeedingIsRefusedInProductionAndFlagsStandAlone(t *testing.T) {
	development := config.Config{DevelopmentCookie: true}
	if err := validateRun(development, runOptions{reseed: true}); err != nil {
		t.Fatal(err)
	}
	for name, options := range map[string]runOptions{"seed": {seedOnly: true}, "reseed": {reseed: true}} {
		if err := validateRun(config.Config{}, options); err == nil {
			t.Errorf("%s was accepted in production", name)
		}
	}
	if err := validateRun(development, runOptions{reseed: true, migrateOnly: true}); err == nil {
		t.Error("two maintenance flags were accepted")
	}
}

func TestReseedReplacesAllDataAndDatesItInThePast(t *testing.T) {
	dir := t.TempDir()
	cfg := config.Config{SQLitePath: filepath.Join(dir, "app.sqlite"), OrisunSQLiteDir: filepath.Join(dir, "events"), OrisunBoundary: "go_orisun_datastar", UploadDir: t.TempDir(), DevelopmentCookie: true}
	start := func(options runOptions) error {
		return run(t.Context(), func() {}, cfg, options, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}
	query := func(path, statement string, into ...any) {
		t.Helper()
		db, err := appdb.Open(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if err := db.QueryRowContext(t.Context(), statement).Scan(into...); err != nil {
			t.Fatal(err)
		}
	}
	user := func() (id string) {
		t.Helper()
		query(cfg.SQLitePath, "SELECT id FROM auth_user WHERE email = 'alex@example.test'", &id)
		return id
	}
	if err := start(runOptions{seedOnly: true}); err != nil {
		t.Fatal(err)
	}
	before := user()

	release, err := appdb.HoldApplicationLock(t.Context(), cfg.SQLitePath, cfg.OrisunSQLiteDir, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := start(runOptions{reseed: true}); !errors.Is(err, appdb.ErrInUse) {
		t.Fatalf("reseeded under a running application: %v", err)
	}
	release()
	if user() != before {
		t.Fatal("a refused reseed deleted data")
	}

	if err := start(runOptions{reseed: true}); err != nil {
		t.Fatal(err)
	}
	if user() == before {
		t.Fatal("the old account survived")
	}
	var events, todos, days int
	var oldest string
	query(filepath.Join(cfg.OrisunSQLiteDir, "go_orisun_datastar.db"), "SELECT count(*) FROM orisun_es_event", &events)
	query(cfg.SQLitePath, "SELECT count(*), count(DISTINCT date(created_at)), strftime('%Y-%m-%dT%H:%M:%SZ', min(created_at)) FROM todo_items", &todos, &days, &oldest)
	began, err := time.Parse(time.RFC3339, oldest)
	if err != nil {
		t.Fatal(err)
	}
	if events != 32 || todos == 0 || days != 2 || time.Since(began) < 7*24*time.Hour {
		t.Fatalf("%d events, %d todos created on %d days since %s", events, todos, days, oldest)
	}
	// Seeding again on the wall clock finds the finished history.
	after := user()
	if err := start(runOptions{seedOnly: true}); err != nil || user() != after {
		t.Fatalf("seed after reseed: %v", err)
	}
}
