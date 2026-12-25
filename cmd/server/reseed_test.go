package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OrisunLabs/go-orisun-datastar/internal/config"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres/postgrestest"
)

func TestReseedTargetMustBeOneLocalDatabase(t *testing.T) {
	local := config.Config{PostgresURL: "postgres://u:p@localhost:5434/app?sslmode=disable", PostgresHost: "127.0.0.1", PostgresPort: "5434", PostgresDatabase: "app"}
	if err := requireReseedTarget(local); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*config.Config){
		"remote URL":        func(c *config.Config) { c.PostgresURL = "postgres://u:p@db.example.test:5434/app" },
		"remote fallback":   func(c *config.Config) { c.PostgresURL = "postgres://u:p@localhost:5434,db.example.test:5434/app" },
		"remote event host": func(c *config.Config) { c.PostgresHost = "10.0.0.5" },
		"other port":        func(c *config.Config) { c.PostgresPort = "5432" },
		"other database":    func(c *config.Config) { c.PostgresDatabase = "events" },
		"unreadable URL":    func(c *config.Config) { c.PostgresURL = "postgres://%" },
	} {
		target := local
		change(&target)
		if err := requireReseedTarget(target); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func TestReseedReplacesAllDataAndDatesItInThePast(t *testing.T) {
	database := postgrestest.Database(t)
	t.Chdir("../..") // Migrations are read from the project root.
	cfg := config.Config{
		PostgresHost: database.Host, PostgresPort: strconv.Itoa(int(database.Port)), PostgresUser: database.User, PostgresPassword: database.Password,
		PostgresDatabase: database.Database, PostgresSSLMode: "disable", OrisunBoundary: "go_orisun_datastar", UploadDir: t.TempDir(), DevelopmentCookie: true,
	}
	cfg.PostgresURL = "postgres://" + database.User + ":" + database.Password + "@" + database.Host + ":" + cfg.PostgresPort + "/" + database.Database + "?sslmode=disable"
	start := func(options runOptions) error {
		return run(t.Context(), func() {}, cfg, options, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}
	if err := start(runOptions{seedOnly: true}); err != nil {
		t.Fatal(err)
	}
	connection, err := pgx.ConnectConfig(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close(context.Background())
	user := func() (id string) {
		t.Helper()
		if err := connection.QueryRow(t.Context(), "SELECT id FROM auth_user WHERE email = 'alex@example.test'").Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	before := user()

	release, err := postgres.HoldApplicationLock(t.Context(), cfg.PostgresURL, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := start(runOptions{reseed: true}); !errors.Is(err, postgres.ErrInUse) {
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
	var oldest time.Time
	if err := connection.QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM go_orisun_datastar_orisun_es_event), count(*), count(DISTINCT created_at::date), min(created_at) FROM todo_items`).Scan(&events, &todos, &days, &oldest); err != nil {
		t.Fatal(err)
	}
	if events != 32 || todos == 0 || days != 2 || time.Since(oldest) < 7*24*time.Hour {
		t.Fatalf("%d events, %d todos created on %d days since %s", events, todos, days, oldest)
	}
	// Seeding again on the wall clock finds the finished history.
	after := user()
	if err := start(runOptions{seedOnly: true}); err != nil || user() != after {
		t.Fatalf("seed after reseed: %v", err)
	}
}
