package announcementchange

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/keyset"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres/postgrestest"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

func TestPostgresChangeProjection(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	maker, checker, record, revision := uuidv7.NewString(), uuidv7.NewString(), uuidv7.NewString(), uuidv7.NewString()
	var events []eventstore.ResolvedEvent
	add := func(event eventstore.DomainEvent, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		n := int64(len(events) + 1)
		events = append(events, eventstore.ResolvedEvent{Event: event, Position: eventstore.Position{Commit: n, Prepare: n}})
	}
	ids := map[string]string{}
	for i, name := range []string{"waiting", "approved", "rejected", "completed", "failed"} {
		ids[name] = uuidv7.NewString()
		change, base := Change{Kind: Define, Title: name, Body: "B"}, (*Base)(nil)
		if name == "failed" {
			change, base = Change{Kind: Retire, Reason: "Closed"}, &Base{record, revision}
		}
		add(NewAnnouncementChangeProposedEvent(ids[name], change, base, maker, at.Add(time.Duration(i)*time.Minute)))
	}
	approvals := map[string]string{}
	for _, name := range []string{"approved", "completed", "failed"} {
		approvals[name] = uuidv7.NewString()
		add(NewAnnouncementChangeApprovedEvent(approvals[name], uuidv7.NewString(), ids[name], checker, at.Add(time.Hour)))
	}
	add(NewAnnouncementChangeRejectedEvent(uuidv7.NewString(), ids["rejected"], "Too long", checker, at.Add(time.Hour)))
	add(NewAnnouncementChangeCompletedEvent(uuidv7.NewString(), OutcomeScopes{AnnouncementChangeProposedID: ids["completed"], AnnouncementChangeApprovedID: approvals["completed"], AnnouncementDefinedID: record}, at.Add(2*time.Hour)))
	add(NewAnnouncementChangeFailedEvent(uuidv7.NewString(), OutcomeScopes{AnnouncementChangeProposedID: ids["failed"], AnnouncementChangeApprovedID: approvals["failed"], AnnouncementRevisedID: record}, at.Add(2*time.Hour)))

	var baseline [][]Item
	for _, size := range []int{len(events), 1, 3} {
		model := NewReadModel(postgrestest.New(t))
		for start := 0; start < len(events); start += size {
			if err := ProjectBatch(t.Context(), events[start:min(start+size, len(events))], model); err != nil {
				t.Fatal(err)
			}
		}
		if err := ProjectBatch(t.Context(), events, model); err != nil {
			t.Fatalf("redelivery: %v", err)
		}
		open, err := model.Open(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		closed, err := model.Closed(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range append(open, closed...) {
			for name, status := range map[string]Status{"waiting": Waiting, "approved": Approved, "rejected": Rejected, "completed": Completed, "failed": Failed} {
				if item.ID == ids[name] && item.Status != status {
					t.Fatalf("%s proposal has status %q", name, item.Status)
				}
			}
		}
		if baseline == nil {
			baseline = [][]Item{open, closed}
		} else if !reflect.DeepEqual(baseline, [][]Item{open, closed}) {
			t.Fatal("rows depend on how delivery was split")
		}
		names := func(items []Item) (got []string) {
			for _, item := range items {
				for name, id := range ids {
					if id == item.ID {
						got = append(got, name)
					}
				}
			}
			return got
		}
		if got := names(open); !reflect.DeepEqual(got, []string{"waiting", "approved"}) {
			t.Fatalf("open: %v", got)
		}
		if got := names(closed); !reflect.DeepEqual(got, []string{"failed", "completed", "rejected"}) {
			t.Fatalf("closed: %v", got)
		}
		if failed := closed[0]; failed.Base == nil || *failed.Base != (Base{record, revision}) || failed.Change != (Change{Kind: Retire, Reason: "Closed"}) || failed.FailedAt == nil || failed.Approval.By != checker {
			t.Fatalf("failed row: %+v", failed)
		}
		if rejected := closed[2]; rejected.RejectionReason != "Too long" || rejected.Rejection.By != checker {
			t.Fatalf("rejected row: %+v", rejected)
		}

		late, err := NewAnnouncementChangeApprovedEvent(uuidv7.NewString(), uuidv7.NewString(), ids["rejected"], checker, at)
		if err != nil {
			t.Fatal(err)
		}
		if err := ProjectBatch(t.Context(), []eventstore.ResolvedEvent{{Event: late, Position: eventstore.Position{Commit: 99, Prepare: 99}}}, model); !errors.Is(err, eventstore.ErrInvalidEvent) {
			t.Fatalf("approved a rejected proposal: %v", err)
		}
	}
}

func TestPostgresRegisterFiltersAndPages(t *testing.T) {
	model := NewReadModel(postgrestest.New(t))
	at := time.Date(2026, 1, 2, 3, 0, 0, 123456000, time.UTC)
	mine, other := uuidv7.NewString(), uuidv7.NewString()
	var events []eventstore.ResolvedEvent
	add := func(event eventstore.DomainEvent, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		n := int64(len(events) + 1)
		events = append(events, eventstore.ResolvedEvent{Event: event, Position: eventstore.Position{Commit: n, Prepare: n}})
	}
	var all, rejected, own []string // Newest first.
	for i := range 11 {
		id, proposer := uuidv7.NewString(), mine
		if i%2 == 1 {
			proposer = other
		}
		// Pairs share a moment, so the ID has to break the tie.
		add(NewAnnouncementChangeProposedEvent(id, Change{Kind: Define, Title: "T", Body: "B"}, nil, proposer, at.Add(time.Duration(i/2)*time.Second)))
		all = append([]string{id}, all...)
		if proposer == mine {
			own = append([]string{id}, own...)
		}
		if i%3 == 0 {
			add(NewAnnouncementChangeRejectedEvent(uuidv7.NewString(), id, "No", uuidv7.NewString(), at.Add(time.Hour)))
			rejected = append([]string{id}, rejected...)
		}
	}
	if err := ProjectBatch(t.Context(), events, model); err != nil {
		t.Fatal(err)
	}
	ids := func(items []Item) (got []string) {
		for _, item := range items {
			got = append(got, item.ID)
		}
		return got
	}
	for name, test := range map[string]struct {
		filter Filter
		want   []string
	}{
		"all":      {Filter{}, all},
		"rejected": {Filter{Status: Rejected}, rejected},
		"own":      {Filter{ProposedBy: mine, Kind: Define}, own},
		"none":     {Filter{Kind: Retire}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var seen []string
			var firsts [][]string
			var cursor keyset.Cursor
			for {
				page, err := model.List(t.Context(), test.filter, cursor, 3)
				if err != nil {
					t.Fatal(err)
				}
				seen, firsts = append(seen, ids(page.Rows)...), append(firsts, ids(page.Rows))
				if page.Older == nil {
					if len(firsts) > 1 {
						back, err := model.List(t.Context(), test.filter, keyset.Cursor{From: page.Newer, Newer: true}, 3)
						if err != nil || !reflect.DeepEqual(ids(back.Rows), firsts[len(firsts)-2]) {
							t.Fatalf("going back: %v, %v", ids(back.Rows), err)
						}
					}
					break
				}
				cursor = keyset.Cursor{From: page.Older}
			}
			if !reflect.DeepEqual(seen, test.want) {
				t.Fatalf("saw %v, want %v", seen, test.want)
			}
		})
	}
	if item, err := model.Get(t.Context(), rejected[0]); err != nil || item.Status != Rejected {
		t.Fatalf("status %q, %v", item.Status, err)
	}
}
