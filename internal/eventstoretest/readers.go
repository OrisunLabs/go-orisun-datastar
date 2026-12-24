package eventstoretest

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// The readers and savers here wrap the real store. Orisun still answers every
// query and makes every consistency check; they only control when a competing
// write happens or when a call fails.

// Match selects the reads a helper acts on. A nil Match selects every read.
type Match func([]eventstore.Criterion) bool

// Reading matches a read with a criterion for eventType that also filters by
// every given key. Select reads by what they ask, not by their order or number
// of criteria, which change with the handler.
func Reading(eventType string, keys ...string) Match {
	return func(criteria []eventstore.Criterion) bool {
		return slices.ContainsFunc(criteria, func(c eventstore.Criterion) bool {
			for _, key := range keys {
				if !slices.ContainsFunc(c.Tags, func(tag eventstore.Tag) bool { return tag.Key == key }) {
					return false
				}
			}
			return slices.Contains(c.Tags, eventstore.Tag{Key: eventstore.EventTypeField, Value: eventType})
		})
	}
}

func (m Match) selects(criteria []eventstore.Criterion) bool { return m == nil || m(criteria) }

type afterRead struct {
	*eventstore.EmbeddedOrisun
	t        testing.TB
	match    Match
	compete  func()
	matching int
}

// AfterRead returns a reader that runs compete once, right after the matching
// read returns, so the command decides on a snapshot that is already stale.
// The test fails if no read matches, because the race never happened, or if a
// second one does, because the command reloaded authority instead of guarding
// its first observation.
func AfterRead(t testing.TB, store *eventstore.EmbeddedOrisun, match Match, compete func()) eventstore.LatestRetriever {
	t.Helper()
	reader := &afterRead{EmbeddedOrisun: store, t: t, match: match, compete: compete}
	t.Cleanup(func() {
		if reader.matching != 1 {
			t.Errorf("command made %d matching reads, want 1", reader.matching)
		}
	})
	return reader
}

func (r *afterRead) GetLatestByCriteria(ctx context.Context, criteria []eventstore.Criterion) (eventstore.LatestByCriteriaResult, error) {
	latest, err := r.EmbeddedOrisun.GetLatestByCriteria(ctx, criteria)
	if err == nil && r.match.selects(criteria) {
		r.matching++
		if r.matching == 1 {
			r.compete()
		}
	}
	return latest, err
}

// raceGate holds the first two matching reads until both have happened.
type raceGate struct {
	*eventstore.EmbeddedOrisun
	match     Match
	arrivals  atomic.Int32
	open      chan struct{}
	abandoned chan struct{}
}

func (g *raceGate) GetLatestByCriteria(ctx context.Context, criteria []eventstore.Criterion) (eventstore.LatestByCriteriaResult, error) {
	latest, err := g.EmbeddedOrisun.GetLatestByCriteria(ctx, criteria)
	if err != nil || !g.match.selects(criteria) {
		return latest, err
	}
	switch g.arrivals.Add(1) {
	case 1:
		select {
		case <-g.open:
		case <-g.abandoned:
			return latest, errors.New("the competing command finished without a matching read")
		}
	case 2:
		close(g.open)
	}
	return latest, nil
}

// Race runs two commands that both finish their matching read before either
// may write, and requires one to succeed and the other to fail with
// eventstore.ErrConflict. Match must select exactly one read per command. The
// commands run on their own goroutines, so they must not call t.Fatal.
func Race(t testing.TB, store *eventstore.EmbeddedOrisun, match Match, first, second func(eventstore.LatestRetriever) error) {
	t.Helper()
	gate := &raceGate{EmbeddedOrisun: store, match: match, open: make(chan struct{}), abandoned: make(chan struct{})}
	results := make(chan error, 2)
	for _, run := range []func(eventstore.LatestRetriever) error{first, second} {
		go func() { results <- run(gate) }()
	}
	one := <-results
	raced := gate.arrivals.Load() >= 2
	if !raced {
		close(gate.abandoned)
	}
	two := <-results
	if !raced {
		t.Fatalf("commands were not raced, one finished before both had read: %v; %v", one, two)
	}
	if !(one == nil && errors.Is(two, eventstore.ErrConflict)) && !(two == nil && errors.Is(one, eventstore.ErrConflict)) {
		t.Fatalf("race outcomes: %v; %v, want one success and one conflict", one, two)
	}
}

// Recorder keeps every observation a command reads, in order.
type Recorder struct {
	*eventstore.EmbeddedOrisun
	Observations []eventstore.ConsistencyObservation
}

func (r *Recorder) GetLatestByCriteria(ctx context.Context, criteria []eventstore.Criterion) (eventstore.LatestByCriteriaResult, error) {
	latest, err := r.EmbeddedOrisun.GetLatestByCriteria(ctx, criteria)
	if err == nil {
		r.Observations = append(r.Observations, eventstore.ConsistencyObservation{Query: eventstore.Query{Criteria: criteria}, Position: latest.ContextPosition})
	}
	return latest, err
}

// Faults fails reads or saves for which the hook returns an error, before they
// reach Orisun. A nil hook never fails.
type Faults struct {
	*eventstore.EmbeddedOrisun
	OnRead func([]eventstore.Criterion) error
	OnSave func([]eventstore.DomainEvent) error
}

func (f *Faults) GetLatestByCriteria(ctx context.Context, criteria []eventstore.Criterion) (eventstore.LatestByCriteriaResult, error) {
	if f.OnRead != nil {
		if err := f.OnRead(criteria); err != nil {
			return eventstore.LatestByCriteriaResult{}, err
		}
	}
	return f.EmbeddedOrisun.GetLatestByCriteria(ctx, criteria)
}

func (f *Faults) SaveEventsV2(ctx context.Context, events []eventstore.DomainEvent, observations []eventstore.ConsistencyObservation) (eventstore.WriteResult, error) {
	if f.OnSave != nil {
		if err := f.OnSave(events); err != nil {
			return eventstore.WriteResult{}, err
		}
	}
	return f.EmbeddedOrisun.SaveEventsV2(ctx, events, observations)
}

// AssertConsistency requires the write to have persisted exactly the wanted
// observations, each with its own position. Tag and criterion order is ignored.
func AssertConsistency(t testing.TB, store *eventstore.EmbeddedOrisun, writeID string, want []eventstore.ConsistencyObservation) {
	t.Helper()
	stored, err := store.GetWriteContext(t.Context(), writeID)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.EqualFunc(stored.Consistency, want, equalObservation) {
		t.Fatalf("stored observations = %+v, want %+v", stored.Consistency, want)
	}
}

func equalObservation(left, right eventstore.ConsistencyObservation) bool {
	canonical := func(criteria []eventstore.Criterion) []string {
		result := make([]string, 0, len(criteria))
		for _, criterion := range criteria {
			tags := map[string]string{}
			for _, tag := range criterion.Tags {
				tags[tag.Key] = tag.Value
			}
			encoded, _ := json.Marshal(tags)
			result = append(result, string(encoded))
		}
		slices.Sort(result)
		return result
	}
	return left.Position == right.Position && slices.Equal(canonical(left.Query.Criteria), canonical(right.Query.Criteria))
}
