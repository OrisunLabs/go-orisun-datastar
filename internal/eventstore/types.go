package eventstore

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrConflict     = errors.New("event position conflict")
	ErrInvalidEvent = errors.New("invalid event")
	// ErrForeignEvent is a wiring mistake: a store was asked for an event type
	// that its boundary's manifest does not list.
	ErrForeignEvent = errors.New("event type belongs to another boundary")
)

type Position struct {
	Commit  int64 `json:"commitPosition"`
	Prepare int64 `json:"preparePosition"`
}

// Key identifies one stored occurrence within a source boundary, not a domain event ID.
// Callers combining boundaries must namespace it by the immutable source boundary.
func (p Position) Key() string {
	return strconv.FormatInt(p.Commit, 10) + "/" + strconv.FormatInt(p.Prepare, 10)
}

var (
	NoEventPosition   = Position{Commit: -1, Prepare: -1}
	LastEventPosition = Position{Commit: 1<<63 - 1, Prepare: 1<<63 - 1}
)

func (p Position) After(other Position) bool {
	if p.Commit != other.Commit {
		return p.Commit > other.Commit
	}
	return p.Prepare > other.Prepare
}

const EventTypeField = "eventType"

type Tag struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type Criterion struct {
	Tags []Tag `json:"tags"`
}

type Query struct {
	Criteria []Criterion `json:"criteria"`
}

// DomainEvent is one fact to save, or as read. It has no identity of its own:
// Orisun identifies an occurrence by its position and a save by its write ID. A
// fact's identity is the <eventType>Id field of its data, read through the
// decoder of its contract.
type DomainEvent struct {
	EventType string         `json:"eventType"`
	Data      map[string]any `json:"data"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

type ResolvedEvent struct {
	WriteID  string      `json:"writeId,omitempty"`
	Position Position    `json:"position"`
	Event    DomainEvent `json:"event"`
}

type LatestCriterionResult struct {
	Criterion Criterion      `json:"criterion"`
	Event     *ResolvedEvent `json:"event,omitempty"`
}

type LatestByCriteriaResult struct {
	Results         []LatestCriterionResult `json:"results"`
	ContextPosition Position                `json:"contextPosition"`
}

type WriteResult struct {
	Position Position `json:"position"`
}

// WriteContext contains the observations persisted and checked by Orisun.
type WriteContext struct {
	WriteID     string
	Consistency []ConsistencyObservation
}

// ConsistencyObservation preserves one exact authoritative read for atomic CCC.
type ConsistencyObservation struct {
	Query    Query    `json:"query"`
	Position Position `json:"position"`
}

type SaverV2 interface {
	SaveEventsV2(context.Context, []DomainEvent, []ConsistencyObservation) (WriteResult, error)
}

// LatestRetriever exposes bounded authority reads to command handlers.
type LatestRetriever interface {
	GetLatestByCriteria(context.Context, []Criterion) (LatestByCriteriaResult, error)
}

type Retriever interface {
	LatestRetriever
	GetEvents(context.Context, Position, int, Direction, Query) ([]ResolvedEvent, error)
}

type Subscriber interface {
	SubscribeToEvents(ctx context.Context, subscriberName string, after Position, query Query, handle func(context.Context, ResolvedEvent) error) error
}

type Store interface {
	SaverV2
	Retriever
	Subscriber
}

type Direction string

const (
	Forward  Direction = "forward"
	Backward Direction = "backward"
)

// Checkpointer stores how far each handler got in one boundary.
type Checkpointer interface {
	Boundary() string
	GetCheckpoint(ctx context.Context, name string) (Position, bool, error)
	UpdateCheckpoint(ctx context.Context, name string, position Position) error
}

type Publisher interface {
	Publish(ctx context.Context, subject string, data any) error
}

type MessageSubscription interface {
	Close() error
}

type MessageSubscriber interface {
	Subscribe(ctx context.Context, subject string, handle func(context.Context, []byte)) (MessageSubscription, error)
}

// Scopes returns plural event ancestry. Entity references belong in ordinary
// payload fields when they cross domain boundaries.
func Scopes(data map[string]any) map[string]any {
	scopes, _ := data["scopes"].(map[string]any)
	return scopes
}

func MustJSON(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(data)
}

func MustData(v any) map[string]any {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	out := map[string]any{}
	if err := json.Unmarshal(data, &out); err != nil {
		panic(err)
	}
	return out
}

func EventsFromLatest(results []LatestCriterionResult) []ResolvedEvent {
	events := make([]ResolvedEvent, 0, len(results))
	seen := make(map[Position]struct{}, len(results))
	for _, result := range results {
		if result.Event == nil {
			continue
		}
		if _, duplicate := seen[result.Event.Position]; duplicate {
			continue
		}
		seen[result.Event.Position] = struct{}{}
		events = append(events, *result.Event)
	}
	sort.SliceStable(events, func(i, j int) bool {
		left := events[i].Position
		right := events[j].Position
		if left.Commit != right.Commit {
			return left.Commit < right.Commit
		}
		return left.Prepare < right.Prepare
	})
	return events
}
