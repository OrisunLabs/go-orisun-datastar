package announcement

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstoretest"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

func must(t testing.TB, event eventstore.DomainEvent, err error) eventstore.DomainEvent {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func facts(t testing.TB, store *eventstore.BoundaryStore, eventType string) []eventstore.ResolvedEvent {
	t.Helper()
	events, err := store.GetEvents(t.Context(), eventstore.NoEventPosition, 100, eventstore.Forward, eventstore.Query{Criteria: []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: eventType}}}}})
	if err != nil {
		t.Fatal(err)
	}
	return events
}

func defined(t testing.TB) (*eventstore.BoundaryStore, string) {
	t.Helper()
	store, id := eventstoretest.New(t), uuidv7.NewString()
	if err := DefineAnnouncementCommandHandler(t.Context(), DefineAnnouncementCommand{AnnouncementDefinedID: id, Terms: Terms{"Hours", "Nine to five"}, DefinedBy: uuidv7.NewString()}, store, store); err != nil {
		t.Fatal(err)
	}
	return store, id
}

func TestEventContractsRejectOtherShapes(t *testing.T) {
	now, id, owner, other := time.Now(), uuidv7.NewString(), uuidv7.NewString(), uuidv7.NewString()
	terms := Terms{"Title", "Body\nsecond line"}
	first, err := NewAnnouncementDefinedEvent(id, terms, owner, now)
	must(t, first, err)
	revised, err := NewAnnouncementRevisedEvent(other, id, "", terms, owner, now)
	must(t, revised, err)
	if _, present := revised.Data["scopes"].(map[string]any)["announcementRevisedId"]; present {
		t.Fatal("a first revision claims to replace one")
	}
	retired, err := NewAnnouncementRetiredEvent(other, id, "Outdated", owner, now)
	must(t, retired, err)
	decode := map[string]func(eventstore.DomainEvent) error{
		AnnouncementDefined: func(e eventstore.DomainEvent) error { _, err := DecodeAnnouncementDefinedEvent(e); return err },
		AnnouncementRevised: func(e eventstore.DomainEvent) error { _, err := DecodeAnnouncementRevisedEvent(e); return err },
		AnnouncementRetired: func(e eventstore.DomainEvent) error { _, err := DecodeAnnouncementRetiredEvent(e); return err },
	}
	for _, event := range []eventstore.DomainEvent{first, revised, retired} {
		for field := range event.Data {
			for name, change := range map[string]func(map[string]any){
				"missing": func(data map[string]any) { delete(data, field) },
				"null":    func(data map[string]any) { data[field] = nil },
				"blank":   func(data map[string]any) { data[field] = " " },
				"extra":   func(data map[string]any) { data["proposalId"] = id },
			} {
				data := map[string]any{}
				for key, value := range event.Data {
					data[key] = value
				}
				change(data)
				if err := decode[event.EventType](eventstore.DomainEvent{EventType: event.EventType, Data: data}); !errors.Is(err, eventstore.ErrInvalidEvent) {
					t.Errorf("%s accepted %s %s: %v", event.EventType, name, field, err)
				}
			}
		}
	}
	if _, err := NewAnnouncementRevisedEvent(other, id, other, terms, owner, now); !errors.Is(err, eventstore.ErrInvalidEvent) {
		t.Fatal("a revision replaced itself")
	}
}

func TestNormalizeTerms(t *testing.T) {
	got, err := NormalizeTerms(Terms{"  Title ", "a\r\nb "})
	if err != nil || got != (Terms{"Title", "a\nb"}) {
		t.Fatalf("%q, %v", got, err)
	}
	for _, bad := range []Terms{{"", "b"}, {"t", " "}, {strings.Repeat("é", MaxTitle+1), "b"}, {"t", strings.Repeat("b", MaxBody+1)}, {"\xff", "b"}} {
		if _, err := NormalizeTerms(bad); err == nil {
			t.Errorf("accepted %.20q", bad)
		}
	}
}

func TestDefineIsIdempotentAndRefusesReassignment(t *testing.T) {
	store := eventstoretest.New(t)
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	command := DefineAnnouncementCommand{AnnouncementDefinedID: uuidv7.NewString(), Terms: Terms{" Hours ", "Nine"}, DefinedBy: uuidv7.NewString()}
	for range 2 {
		if err := DefineAnnouncementCommandHandler(commandclock.WithNow(t.Context(), at), command, store, store); err != nil {
			t.Fatal(err)
		}
	}
	saved := facts(t, store, AnnouncementDefined)
	if len(saved) != 1 || saved[0].Event.Data["title"] != "Hours" || saved[0].Event.Data["definedAt"] != "2026-01-02T03:04:05Z" {
		t.Fatalf("unexpected facts: %v", saved)
	}
	command.Terms.Body = "Ten"
	if err := DefineAnnouncementCommandHandler(t.Context(), command, store, store); !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("identity reassigned: %v", err)
	}
}

func TestReviseChainsRevisionsAndNamesWhatDefeatedIt(t *testing.T) {
	store, id := defined(t)
	author := uuidv7.NewString()
	revise := func(operation, base, body string) error {
		return ReviseAnnouncementCommandHandler(t.Context(), ReviseAnnouncementCommand{AnnouncementRevisedID: operation, AnnouncementDefinedID: id, BaseRevisionID: base, Terms: Terms{"Hours", body}, RevisedBy: author}, store, store)
	}
	first, second := uuidv7.NewString(), uuidv7.NewString()
	if err := revise(first, "", "Nine to five"); !errors.Is(err, ErrUnchanged) {
		t.Fatalf("no-op revision: %v", err)
	}
	if err := revise(first, "", "Ten to six"); err != nil {
		t.Fatal(err)
	}
	var moved *RevisedError
	if err := revise(second, "", "Eight to four"); !errors.As(err, &moved) || moved.AnnouncementRevisedID != first {
		t.Fatalf("stale revision: %v", err)
	}
	if err := revise(second, first, "Eight to four"); err != nil {
		t.Fatal(err)
	}
	// The first operation keeps its outcome after a later revision.
	if err := revise(first, "", "Ten to six"); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if err := revise(first, "", "Other"); !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("operation reassigned: %v", err)
	}
	if saved := facts(t, store, AnnouncementRevised); len(saved) != 2 {
		t.Fatalf("saved %d revisions", len(saved))
	}
	retirement := RetireAnnouncementCommand{AnnouncementRetiredID: uuidv7.NewString(), AnnouncementDefinedID: id, BaseRevisionID: second, Reason: "Closed", RetiredBy: author}
	for range 2 {
		if err := RetireAnnouncementCommandHandler(t.Context(), retirement, store, store); err != nil {
			t.Fatal(err)
		}
	}
	var gone *RetiredError
	if err := revise(uuidv7.NewString(), second, "Again"); !errors.As(err, &gone) || gone.AnnouncementRetiredID != retirement.AnnouncementRetiredID {
		t.Fatalf("revised a retired announcement: %v", err)
	}
	retirement.AnnouncementRetiredID = uuidv7.NewString()
	if err := RetireAnnouncementCommandHandler(t.Context(), retirement, store, store); !errors.As(err, &gone) {
		t.Fatalf("retired twice: %v", err)
	}
	retirement.AnnouncementDefinedID = uuidv7.NewString()
	if err := RetireAnnouncementCommandHandler(t.Context(), retirement, store, store); !errors.Is(err, eventstore.ErrNotFound) {
		t.Fatalf("retired nothing: %v", err)
	}
}

func TestConcurrentRecordChangesKeepOne(t *testing.T) {
	store, id := defined(t)
	author := uuidv7.NewString()
	eventstoretest.Race(t, store, eventstoretest.Reading(AnnouncementRevised, ScopeDefinedIDField),
		func(reader eventstore.LatestRetriever) error {
			return ReviseAnnouncementCommandHandler(t.Context(), ReviseAnnouncementCommand{AnnouncementRevisedID: uuidv7.NewString(), AnnouncementDefinedID: id, Terms: Terms{"Hours", "Ten"}, RevisedBy: author}, store, reader)
		},
		func(reader eventstore.LatestRetriever) error {
			return RetireAnnouncementCommandHandler(t.Context(), RetireAnnouncementCommand{AnnouncementRetiredID: uuidv7.NewString(), AnnouncementDefinedID: id, Reason: "Closed", RetiredBy: author}, store, reader)
		})
	if count := len(facts(t, store, AnnouncementRevised)) + len(facts(t, store, AnnouncementRetired)); count != 1 {
		t.Fatalf("%d changes won", count)
	}
}
