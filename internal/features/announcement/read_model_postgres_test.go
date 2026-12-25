package announcement

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres/postgrestest"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

func history(t *testing.T) (id, retired string, events []eventstore.ResolvedEvent) {
	id, retired = uuidv7.NewString(), uuidv7.NewString()
	owner, revision := uuidv7.NewString(), uuidv7.NewString()
	at := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	add := func(event eventstore.DomainEvent, err error) {
		n := int64(len(events) + 1)
		events = append(events, eventstore.ResolvedEvent{Event: must(t, event, err), Position: eventstore.Position{Commit: n, Prepare: n}})
	}
	add(NewAnnouncementDefinedEvent(id, Terms{"Hours", "Nine"}, owner, at))
	add(NewAnnouncementDefinedEvent(retired, Terms{"Old", "Gone soon"}, owner, at))
	add(NewAnnouncementRevisedEvent(revision, id, "", Terms{"Hours", "Ten"}, owner, at.Add(time.Hour)))
	add(NewAnnouncementRetiredEvent(uuidv7.NewString(), retired, "Outdated", owner, at.Add(2*time.Hour)))
	return id, retired, events
}

func TestPostgresAnnouncementProjection(t *testing.T) {
	id, retired, events := history(t)
	var baseline map[string]Announcement
	for _, sizes := range [][]int{{4}, {1, 1, 1, 1}, {3, 1}} {
		model := NewReadModel(postgrestest.New(t))
		offset := 0
		for _, size := range sizes {
			if err := ProjectBatch(t.Context(), events[offset:offset+size], model); err != nil {
				t.Fatal(err)
			}
			offset += size
		}
		if err := ProjectBatch(t.Context(), events, model); err != nil {
			t.Fatalf("redelivery: %v", err)
		}
		rows, err := model.ByID(t.Context(), []string{id, retired, uuidv7.NewString()})
		if err != nil || len(rows) != 2 {
			t.Fatalf("%v, %v", rows, err)
		}
		if baseline == nil {
			baseline = rows
		} else if !reflect.DeepEqual(baseline, rows) {
			t.Fatal("rows depend on how delivery was split")
		}
		list, err := model.List(t.Context())
		if err != nil || len(list) != 1 || list[0].ID != id || list[0].Body != "Ten" || list[0].RevisionID == "" {
			t.Fatalf("list: %+v, %v", list, err)
		}
		if row, err := model.Get(t.Context(), retired); err != nil || row.RetiredAt == nil {
			t.Fatalf("retired row: %+v, %v", row, err)
		}
		if _, err := model.Get(t.Context(), uuidv7.NewString()); !errors.Is(err, eventstore.ErrNotFound) {
			t.Fatalf("unknown row: %v", err)
		}
	}
}

func TestPostgresAnnouncementProjectionRollsBackBrokenBatch(t *testing.T) {
	_, _, events := history(t)
	model := NewReadModel(postgrestest.New(t))
	orphan := []eventstore.ResolvedEvent{events[0], events[3]}
	if err := ProjectBatch(t.Context(), orphan, model); !errors.Is(err, eventstore.ErrInvalidEvent) {
		t.Fatalf("orphan retirement: %v", err)
	}
	if list, err := model.List(t.Context()); err != nil || len(list) != 0 {
		t.Fatalf("partial batch kept: %v, %v", list, err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := ProjectBatch(canceled, events, model); err == nil {
		t.Fatal("canceled batch reported success")
	}
}
