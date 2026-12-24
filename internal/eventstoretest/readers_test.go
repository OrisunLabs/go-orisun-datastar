package eventstoretest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

const noted = "Noted"

// note is a minimal command: read whether anything was noted, then note once.
func note(ctx context.Context, saver eventstore.SaverV2, reader eventstore.LatestRetriever) error {
	criteria := []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: noted}, {Key: "topic", Value: "a"}}}}
	latest, err := reader.GetLatestByCriteria(ctx, criteria)
	if err != nil {
		return err
	}
	id := uuidv7.NewString()
	_, err = saver.SaveEventsV2(ctx, []eventstore.DomainEvent{{EventID: id, EventType: noted, Data: map[string]any{"notedId": id, "topic": "a"}}},
		[]eventstore.ConsistencyObservation{{Query: eventstore.Query{Criteria: criteria}, Position: latest.ContextPosition}})
	return err
}

func occurrences(t *testing.T, store *eventstore.EmbeddedOrisun) []eventstore.ResolvedEvent {
	t.Helper()
	events, err := store.GetEvents(t.Context(), eventstore.NoEventPosition, 100, eventstore.Forward, eventstore.Query{})
	if err != nil {
		t.Fatal(err)
	}
	return events
}

// failures records what a helper reports, so its own checks can be tested.
type failures struct {
	testing.TB
	messages []string
	cleanups []func()
}

type stopped struct{}

func (f *failures) Helper()          {}
func (f *failures) Cleanup(c func()) { f.cleanups = append(f.cleanups, c) }
func (f *failures) Errorf(format string, args ...any) {
	f.messages = append(f.messages, fmt.Sprintf(format, args...))
}
func (f *failures) Fatalf(format string, args ...any) {
	f.Errorf(format, args...)
	panic(stopped{})
}

func reported(t *testing.T, run func(testing.TB)) string {
	t.Helper()
	recorder := &failures{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(stopped); !ok {
					panic(r)
				}
			}
		}()
		run(recorder)
	}()
	for _, cleanup := range recorder.cleanups {
		cleanup()
	}
	return strings.Join(recorder.messages, "\n")
}

func TestReadingMatchesTypeAndKeysOfOneCriterion(t *testing.T) {
	criteria := []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: noted}, {Key: "topic", Value: "a"}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: "Other"}, {Key: "owner", Value: "b"}}},
	}
	if !Reading(noted)(criteria) || !Reading(noted, "topic")(criteria) {
		t.Fatal("matching read missed")
	}
	if Reading("Absent")(criteria) || Reading(noted, "owner")(criteria) {
		t.Fatal("matched across criteria")
	}
}

func TestAfterReadMakesTheSnapshotStale(t *testing.T) {
	store := New(t)
	reader := AfterRead(t, store, Reading(noted), func() {
		if err := note(t.Context(), store, store); err != nil {
			t.Fatal(err)
		}
	})
	if err := note(t.Context(), store, reader); !errors.Is(err, eventstore.ErrConflict) || len(occurrences(t, store)) != 1 {
		t.Fatalf("stale write: %v", err)
	}
}

func TestAfterReadReportsMissingAndRepeatedReads(t *testing.T) {
	store := New(t)
	if got := reported(t, func(tb testing.TB) { AfterRead(tb, store, Reading("Absent"), func() {}) }); !strings.Contains(got, "made 0 matching reads") {
		t.Fatalf("missing read: %q", got)
	}
	got := reported(t, func(tb testing.TB) {
		reader := AfterRead(tb, store, nil, func() {})
		for range 2 {
			if _, err := reader.GetLatestByCriteria(t.Context(), []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: noted}}}}); err != nil {
				t.Error(err)
			}
		}
	})
	if !strings.Contains(got, "made 2 matching reads") {
		t.Fatalf("repeated read: %q", got)
	}
}

func TestRaceLetsExactlyOneCommandWrite(t *testing.T) {
	store := New(t)
	run := func(reader eventstore.LatestRetriever) error { return note(t.Context(), store, reader) }
	Race(t, store, Reading(noted), run, run)
	if len(occurrences(t, store)) != 1 {
		t.Fatal("both commands wrote")
	}
}

func TestRaceReportsCommandsThatNeverMet(t *testing.T) {
	store := New(t)
	run := func(reader eventstore.LatestRetriever) error { return note(t.Context(), store, reader) }
	skip := func(eventstore.LatestRetriever) error { return nil }
	for name, other := range map[string]func(eventstore.LatestRetriever) error{"one read": run, "no reads": skip} {
		if got := reported(t, func(tb testing.TB) { Race(tb, store, Reading(noted), skip, other) }); !strings.Contains(got, "not raced") {
			t.Fatalf("%s: %q", name, got)
		}
	}
}

func TestFaultsStopCallsBeforeTheStore(t *testing.T) {
	store, failure := New(t), errors.New("unavailable")
	faults := &Faults{EmbeddedOrisun: store, OnRead: func([]eventstore.Criterion) error { return failure }}
	if err := note(t.Context(), faults, faults); !errors.Is(err, failure) {
		t.Fatalf("read fault: %v", err)
	}
	faults.OnRead, faults.OnSave = nil, func([]eventstore.DomainEvent) error { return failure }
	if err := note(t.Context(), faults, faults); !errors.Is(err, failure) || len(occurrences(t, store)) != 0 {
		t.Fatalf("save fault: %v", err)
	}
	faults.OnSave = nil
	if err := note(t.Context(), faults, faults); err != nil {
		t.Fatal(err)
	}
}

func TestAssertConsistencyComparesQueryAndPosition(t *testing.T) {
	store := New(t)
	recorder := &Recorder{EmbeddedOrisun: store}
	if err := note(t.Context(), store, recorder); err != nil {
		t.Fatal(err)
	}
	writeID := occurrences(t, store)[0].WriteID
	AssertConsistency(t, store, writeID, recorder.Observations)
	moved := []eventstore.ConsistencyObservation{{Query: recorder.Observations[0].Query, Position: eventstore.Position{Commit: 99, Prepare: 99}}}
	for name, wrong := range map[string][]eventstore.ConsistencyObservation{"position": moved, "count": nil} {
		if got := reported(t, func(tb testing.TB) { AssertConsistency(tb, store, writeID, wrong) }); got == "" {
			t.Fatalf("accepted a different %s", name)
		}
	}
}
