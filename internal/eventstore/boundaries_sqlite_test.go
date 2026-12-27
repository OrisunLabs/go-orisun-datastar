package eventstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/sqlitetest"
)

// Two boundaries in one running event store, each with a handler of the same
// name: neither sees, blocks or checkpoints the other's events.
func TestBoundariesAreIndependentEventLogs(t *testing.T) {
	pool := sqlitetest.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	runtime, err := eventstore.StartEmbeddedOrisun(ctx, eventstore.EmbeddedConfig{
		SQLiteDir: t.TempDir(), NATSStoreDir: t.TempDir(), LogLevel: "error",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close(context.Background())

	const handlerName = "read_model"
	open := func(boundary, eventType string) *eventstore.BoundaryStore {
		store, err := runtime.OpenBoundary(ctx, eventstore.Manifest{
			Boundary: boundary, EventTypes: []string{eventType}, EventHandlers: []string{handlerName},
			Indexes: []eventstore.BoundaryIndexDefinition{{Name: "own_id", Fields: []string{eventstore.OwnIDField(eventType)}, EventTypes: []string{eventType}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	orders, billing := open("orders", "OrderPlaced"), open("billing", "InvoicePaid")
	if _, err := runtime.OpenBoundary(ctx, eventstore.Manifest{Boundary: "orders", EventTypes: []string{"Other"}}); err == nil {
		t.Fatal("a second manifest claimed an open boundary")
	}

	save := func(store *eventstore.BoundaryStore, eventType, id string, seen []eventstore.ConsistencyObservation) eventstore.Position {
		saved, err := store.SaveEventsV2(ctx, []eventstore.DomainEvent{{EventType: eventType, Data: map[string]any{eventstore.OwnIDField(eventType): id}}}, seen)
		if err != nil {
			t.Fatal(err)
		}
		return saved.Position
	}
	criteria := []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: "OrderPlaced"}}}}
	save(orders, "OrderPlaced", "o1", nil)
	latest, err := orders.GetLatestByCriteria(ctx, criteria)
	if err != nil {
		t.Fatal(err)
	}
	seen := []eventstore.ConsistencyObservation{{Query: eventstore.Query{Criteria: criteria}, Position: latest.ContextPosition}}
	paid := save(billing, "InvoicePaid", "i1", nil)
	placed := save(orders, "OrderPlaced", "o2", seen) // The save in billing is no conflict here.
	if _, err := orders.SaveEventsV2(ctx, []eventstore.DomainEvent{{EventType: "OrderPlaced", Data: map[string]any{"orderPlacedId": "o3"}}}, seen); !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("stale save: error = %v, want ErrConflict", err)
	}
	if _, err := orders.SaveEventsV2(ctx, []eventstore.DomainEvent{{EventType: "InvoicePaid"}}, nil); !errors.Is(err, eventstore.ErrForeignEvent) {
		t.Fatalf("foreign save: error = %v, want ErrForeignEvent", err)
	}

	for _, source := range []struct {
		store     *eventstore.BoundaryStore
		eventType string
		want      []string
		last      eventstore.Position
	}{{orders, "OrderPlaced", []string{"o1", "o2"}, placed}, {billing, "InvoicePaid", []string{"i1"}, paid}} {
		delivered := make(chan string, 10)
		checkpoints := eventstore.NewSQLiteCheckpointer(pool, source.store.Boundary())
		handler, err := eventstore.NewGlobalEventHandler(eventstore.GlobalEventHandlerConfig{
			// An empty query reads the whole boundary.
			Subscriber: source.store, Checkpointer: checkpoints, Name: handlerName,
			HandleEvents: eventstore.HandleEach(func(_ context.Context, event eventstore.ResolvedEvent) error {
				id, _ := event.Event.Data[eventstore.OwnIDField(source.eventType)].(string)
				delivered <- id
				return nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := handler.StartSubscribing(ctx); err != nil {
			t.Fatal(err)
		}
		for _, want := range source.want {
			select {
			case got := <-delivered:
				if got != want {
					t.Fatalf("%s delivered %q, want %q", source.store.Boundary(), got, want)
				}
			case <-ctx.Done():
				t.Fatalf("%s never delivered %q", source.store.Boundary(), want)
			}
		}
		for {
			position, found, err := checkpoints.GetCheckpoint(ctx, handlerName)
			if err != nil {
				t.Fatal(err)
			}
			if found && position == source.last {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		defer handler.StopSubscribing()
	}
	if _, err := eventstore.NewGlobalEventHandler(eventstore.GlobalEventHandlerConfig{
		Subscriber: orders, Checkpointer: eventstore.NewSQLiteCheckpointer(pool, "billing"), Name: handlerName,
		HandleEvents: func(context.Context, []eventstore.ResolvedEvent) error { return nil },
	}); err == nil {
		t.Fatal("a handler accepted the checkpoints of another boundary")
	}
}

// A browser that leaves in the middle of a command must not break the event
// store for others.
func TestCanceledReadsLeaveTheStoreUsable(t *testing.T) {
	runtime, err := eventstore.StartEmbeddedOrisun(t.Context(), eventstore.EmbeddedConfig{SQLiteDir: t.TempDir(), NATSStoreDir: t.TempDir(), LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close(context.Background())
	store, err := runtime.OpenBoundary(t.Context(), eventstore.Manifest{Boundary: "orders", EventTypes: []string{"OrderPlaced"}})
	if err != nil {
		t.Fatal(err)
	}
	criteria := []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: "OrderPlaced"}}}}
	for i := range 2000 {
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(i%200)*time.Microsecond)
		_, _ = store.GetLatestByCriteria(ctx, criteria)
		cancel()
		if _, err := store.GetLatestByCriteria(t.Context(), criteria); err != nil {
			t.Fatalf("read after %d canceled ones: %v", i+1, err)
		}
	}
}
