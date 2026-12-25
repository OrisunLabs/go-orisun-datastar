package eventstore_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventcatalog"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres/postgrestest"
)

// Another client's open transaction must delay the first start, not break it.
func TestOpenBoundaryWaitsForOlderTransaction(t *testing.T) {
	database := postgrestest.Database(t)
	runtime, err := eventstore.StartEmbeddedOrisun(t.Context(), eventstore.EmbeddedConfig{
		PostgresHost: database.Host, PostgresPort: strconv.Itoa(int(database.Port)),
		PostgresUser: database.User, PostgresPassword: database.Password, PostgresDatabase: database.Database,
		NATSStoreDir: t.TempDir(), LogLevel: "error",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close(context.Background())
	other, err := pgx.ConnectConfig(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close(context.Background())
	if _, err := other.Exec(t.Context(), "BEGIN; SELECT pg_current_xact_id()"); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	const open = time.Second
	time.AfterFunc(open, func() {
		_, err := other.Exec(context.Background(), "ROLLBACK")
		ended <- err
	})
	start := time.Now()
	if _, err := runtime.OpenBoundary(t.Context(), eventcatalog.Application("app")); err != nil {
		t.Fatal(err)
	}
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < open {
		t.Fatal("the transaction delayed nothing, so this test proves nothing")
	}
}

func TestEmbeddedOrisunRequiresEveryConnectionSetting(t *testing.T) {
	if runtime, err := eventstore.StartEmbeddedOrisun(t.Context(), eventstore.EmbeddedConfig{PostgresHost: "127.0.0.1", PostgresPort: "1", PostgresUser: "u", PostgresDatabase: "d"}); err == nil {
		runtime.Close(context.Background())
		t.Fatal("empty password accepted")
	}
}
