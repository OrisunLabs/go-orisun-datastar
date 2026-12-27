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
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

// Another client's open transaction must delay neither a first start nor the
// delivery of events.
func TestOpenTransactionDelaysNothing(t *testing.T) {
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

	// Shorter than the 10 seconds after which an idle subscription looks for
	// events by itself.
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	manifest := eventcatalog.Application("app")
	store, err := runtime.OpenBoundary(ctx, manifest)
	if err != nil {
		t.Fatal(err)
	}
	const eventType = "TodoCreated"
	received := make(chan eventstore.ResolvedEvent, 1)
	stopped := make(chan error, 1)
	go func() {
		stopped <- store.SubscribeToEvents(ctx, "open-transaction", eventstore.NoEventPosition,
			eventstore.Query{Criteria: []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: eventType}}}}},
			func(_ context.Context, event eventstore.ResolvedEvent) error {
				received <- event
				return nil
			})
	}()
	id := uuidv7.NewString()
	if _, err := store.SaveEventsV2(ctx, []eventstore.DomainEvent{{EventType: eventType, Data: map[string]any{"todoCreatedId": id}}}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case event := <-received:
		if event.Event.Data["todoCreatedId"] != id {
			t.Fatalf("received %+v", event)
		}
	case err := <-stopped:
		t.Fatalf("subscription ended: %v", err)
	case <-ctx.Done():
		t.Fatal("the open transaction held the event back")
	}
	if other.PgConn().TxStatus() != 'T' {
		t.Fatal("the other transaction was not open, so this test proves nothing")
	}
}

func TestEmbeddedOrisunRequiresEveryConnectionSetting(t *testing.T) {
	if runtime, err := eventstore.StartEmbeddedOrisun(t.Context(), eventstore.EmbeddedConfig{PostgresHost: "127.0.0.1", PostgresPort: "1", PostgresUser: "u", PostgresDatabase: "d"}); err == nil {
		runtime.Close(context.Background())
		t.Fatal("empty password accepted")
	}
}
