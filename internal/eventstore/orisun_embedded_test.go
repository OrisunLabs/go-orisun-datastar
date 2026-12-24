package eventstore

import (
	"context"
	"errors"
	"reflect"
	"testing"

	orisunapi "github.com/OrisunLabs/Orisun/orisun"
)

func TestEnvelopeSelectorsMappedAcrossReadAndWriteQueries(t *testing.T) {
	query := Query{Criteria: []Criterion{{Tags: []Tag{
		{Key: EventTypeField, Value: "Created"},
		{Key: "eventId", Value: "id"},
		{Key: "scopes.todoCreatedId", Value: "user"},
	}}}}
	want := []string{"__eventType", "__eventId", "scopes.todoCreatedId"}
	for i, key := range want {
		if got := toOrisunQuery(query).Criteria[0].Tags[i].Key; got != key {
			t.Fatalf("write query selector: got %q, want %q", got, key)
		}
		if got := toOrisunReadCriteria(query.Criteria)[0].Tags[i].Key; got != key {
			t.Fatalf("read selector: got %q, want %q", got, key)
		}
		if got := toOrisunCoreQuery(query).Criteria[0].Tags[i].Key; got != key {
			t.Fatalf("subscription selector: got %q, want %q", got, key)
		}
	}
}

func TestLatestResultsDeduplicateOnlyFullStoredPosition(t *testing.T) {
	first := ResolvedEvent{Position: Position{Commit: 1, Prepare: 1}, Event: DomainEvent{EventID: "same-id"}}
	second := ResolvedEvent{Position: Position{Commit: 1, Prepare: 2}, Event: DomainEvent{EventID: "same-id"}}
	got := EventsFromLatest([]LatestCriterionResult{{Event: &second}, {Event: &first}, {Event: &first}})
	if !reflect.DeepEqual(got, []ResolvedEvent{first, second}) {
		t.Fatalf("occurrences: %#v", got)
	}
}

const priorEventID = "01900000-0000-7000-8000-000000000002"

type recordingBoundaryClient struct {
	OrisunBoundaryClient
	saves int
}

func (c *recordingBoundaryClient) SaveEventsV2(context.Context, []orisunapi.EventWithMapTags, string, []*orisunapi.ConsistencyObservation) (*orisunapi.Position, error) {
	c.saves++
	return &orisunapi.Position{}, nil
}

func TestSaveRejectsInvalidScopesBeforeWrite(t *testing.T) {
	for name, data := range map[string]map[string]any{
		"singular scope":     {"scope": map[string]any{"priorEventId": priorEventID}},
		"flattened scope":    {"scopes.priorEventId": priorEventID},
		"non-object":         {"scopes": []any{priorEventID}},
		"empty":              {"scopes": map[string]any{}},
		"non-event field":    {"scopes": map[string]any{"businessDate": priorEventID}},
		"non-camel field":    {"scopes": map[string]any{"prior_event_id": priorEventID}},
		"uppercase field":    {"scopes": map[string]any{"PriorEventId": priorEventID}},
		"non-string value":   {"scopes": map[string]any{"priorEventId": 42}},
		"invalid UUID":       {"scopes": map[string]any{"priorEventId": "not-a-uuid"}},
		"zero UUID":          {"scopes": map[string]any{"priorEventId": "00000000-0000-0000-0000-000000000000"}},
		"non-canonical UUID": {"scopes": map[string]any{"priorEventId": "01900000-0000-7000-8000-00000000000A"}},
	} {
		t.Run(name, func(t *testing.T) {
			client := &recordingBoundaryClient{}
			_, err := NewOrisunBoundaryStore(client, "app").SaveEventsV2(t.Context(), []DomainEvent{{EventType: "Changed", Data: data}}, nil)
			if !errors.Is(err, ErrInvalidEvent) || client.saves != 0 {
				t.Fatalf("error = %v saves = %d, want invalid event and no write", err, client.saves)
			}
		})
	}
	client := &recordingBoundaryClient{}
	valid := []DomainEvent{{EventType: "Created", Data: map[string]any{}}, {EventType: "Changed", Data: map[string]any{"scopes": map[string]any{"priorEventId": priorEventID}}}}
	if _, err := NewOrisunBoundaryStore(client, "app").SaveEventsV2(t.Context(), valid, nil); err != nil || client.saves != 1 {
		t.Fatalf("error = %v saves = %d", err, client.saves)
	}
}

func TestDecodeStoredEventDataValidatesScopes(t *testing.T) {
	data, err := decodeOrisunEventData(`{"title":"a","scopes.priorEventId":"` + priorEventID + `"}`)
	if err != nil || !reflect.DeepEqual(data, map[string]any{"title": "a", "scopes": map[string]any{"priorEventId": priorEventID}}) {
		t.Fatalf("data = %#v error = %v", data, err)
	}
	for _, encoded := range []string{
		`{"scope.priorEventId":"` + priorEventID + `"}`,
		`{"scopes":{}}`,
		`{"scopes.businessDate":"` + priorEventID + `"}`,
		`{"scopes.priorEventId":"not-a-uuid"}`,
	} {
		if _, err := decodeOrisunEventData(encoded); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("encoded = %s error = %v, want invalid event", encoded, err)
		}
	}
}
