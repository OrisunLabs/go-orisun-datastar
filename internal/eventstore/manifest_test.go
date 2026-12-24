package eventstore

import (
	"errors"
	"strings"
	"testing"
)

func TestManifestRejectsMistakes(t *testing.T) {
	valid := func() Manifest {
		return Manifest{
			Boundary: "orders", EventTypes: []string{"OrderPlaced", "OrderShipped"}, EventHandlers: []string{"orders_read_model"},
			Indexes: []BoundaryIndexDefinition{{Name: "order_ancestry", Fields: []string{"scopes.orderPlacedId"}, EventTypes: []string{"OrderShipped"}}},
		}
	}
	if err := valid().Validate(); err != nil {
		t.Fatal(err)
	}
	for name, spoil := range map[string]func(*Manifest){
		"boundary name":          func(m *Manifest) { m.Boundary = "order-items" },
		"no event types":         func(m *Manifest) { m.EventTypes = nil },
		"event type twice":       func(m *Manifest) { m.EventTypes = append(m.EventTypes, "OrderPlaced") },
		"blank handler":          func(m *Manifest) { m.EventHandlers = []string{""} },
		"handler twice":          func(m *Manifest) { m.EventHandlers = append(m.EventHandlers, "orders_read_model") },
		"index twice":            func(m *Manifest) { m.Indexes = append(m.Indexes, m.Indexes[0]) },
		"index without fields":   func(m *Manifest) { m.Indexes[0].Fields = nil },
		"index without types":    func(m *Manifest) { m.Indexes[0].EventTypes = nil },
		"index on foreign event": func(m *Manifest) { m.Indexes[0].EventTypes = []string{"InvoicePaid"} },
		"index on foreign scope": func(m *Manifest) { m.Indexes[0].Fields = []string{"scopes.invoicePaidId"} },
		"index name too long":    func(m *Manifest) { m.Indexes[0].Name = strings.Repeat("a", 53) },
	} {
		manifest := valid()
		spoil(&manifest)
		if err := manifest.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestBoundaryStoreRefusesEventsOfAnotherBoundary(t *testing.T) {
	// The embedded nil client panics if a refused call reaches it.
	client := &recordingBoundaryClient{}
	store := &BoundaryStore{client: client, boundary: "orders", owned: map[string]struct{}{"OrderPlaced": {}}}
	foreign := []Criterion{
		{Tags: []Tag{{Key: EventTypeField, Value: "OrderPlaced"}}},
		{Tags: []Tag{{Key: "invoicePaidId", Value: "x"}, {Key: EventTypeField, Value: "InvoicePaid"}}},
	}
	placed := []DomainEvent{{EventType: "OrderPlaced", Data: map[string]any{}}}
	for name, call := range map[string]func() error{
		"save": func() error {
			_, err := store.SaveEventsV2(t.Context(), []DomainEvent{placed[0], {EventType: "InvoicePaid"}}, nil)
			return err
		},
		"consistency": func() error {
			_, err := store.SaveEventsV2(t.Context(), placed, []ConsistencyObservation{{Query: Query{Criteria: foreign}}})
			return err
		},
		"read": func() error {
			_, err := store.GetEvents(t.Context(), NoEventPosition, 1, Forward, Query{Criteria: foreign})
			return err
		},
		"latest": func() error {
			_, err := store.GetLatestByCriteria(t.Context(), foreign)
			return err
		},
		"subscribe": func() error {
			return store.SubscribeToEvents(t.Context(), "handler", NoEventPosition, Query{Criteria: foreign}, nil)
		},
	} {
		if err := call(); !errors.Is(err, ErrForeignEvent) {
			t.Errorf("%s: error = %v, want ErrForeignEvent", name, err)
		}
	}
	if client.saves != 0 {
		t.Fatal("a refused save reached storage")
	}
	if _, err := store.SaveEventsV2(t.Context(), placed, nil); err != nil || client.saves != 1 {
		t.Fatalf("own event: error = %v, saves = %d", err, client.saves)
	}
}
