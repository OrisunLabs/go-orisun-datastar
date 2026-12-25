package announcementchange

import (
	"errors"
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstoretest"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

type board struct {
	*testing.T
	store          *eventstore.BoundaryStore
	maker, checker string
	execution      *ExecutionEventHandler
	completion     *CompletionEventHandler
}

func newBoard(t *testing.T) board {
	store := eventstoretest.New(t)
	return board{T: t, store: store, maker: uuidv7.NewString(), checker: uuidv7.NewString(),
		execution: &ExecutionEventHandler{saver: store, retriever: store}, completion: &CompletionEventHandler{saver: store, retriever: store}}
}

func (b board) facts(eventType string) []eventstore.ResolvedEvent {
	b.Helper()
	events, err := b.store.GetEvents(b.Context(), eventstore.NoEventPosition, 100, eventstore.Forward, eventstore.Query{Criteria: []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: eventType}}}}})
	if err != nil {
		b.Fatal(err)
	}
	return events
}

func (b board) count(eventType string, want int) {
	b.Helper()
	if got := len(b.facts(eventType)); got != want {
		b.Fatalf("%d %s facts, want %d", got, eventType, want)
	}
}

func (b board) must(err error) {
	b.Helper()
	if err != nil {
		b.Fatal(err)
	}
}

func (b board) propose(change Change, base *Base) string {
	b.Helper()
	id := uuidv7.NewString()
	b.must(ProposeAnnouncementChangeCommandHandler(b.Context(), ProposeAnnouncementChangeCommand{AnnouncementChangeProposedID: id, Change: change, Base: base, ProposedBy: b.maker}, b.store, b.store))
	return id
}

func (b board) approve(id string) eventstore.ResolvedEvent {
	b.Helper()
	b.must(ApproveAnnouncementChangeCommandHandler(b.Context(), ApproveAnnouncementChangeCommand{AnnouncementChangeProposedID: id, ApprovedBy: b.checker}, b.store, b.store))
	for _, fact := range b.facts(AnnouncementChangeApproved) {
		if value, err := DecodeAnnouncementChangeApprovedEvent(fact.Event); err == nil && value.Scopes.AnnouncementChangeProposedID == id {
			return fact
		}
	}
	b.Fatal("no approval was stored")
	return eventstore.ResolvedEvent{}
}

// published defines an announcement on the record directly.
func (b board) published() string {
	b.Helper()
	id := uuidv7.NewString()
	b.must(announcement.DefineAnnouncementCommandHandler(b.Context(), announcement.DefineAnnouncementCommand{AnnouncementDefinedID: id, Terms: announcement.Terms{Title: "Hours", Body: "Nine"}, DefinedBy: b.maker}, b.store, b.store))
	return id
}

func operation(t *testing.T, fact eventstore.ResolvedEvent) string {
	t.Helper()
	value, err := DecodeAnnouncementChangeApprovedEvent(fact.Event)
	if err != nil {
		t.Fatal(err)
	}
	return value.OperationID
}

func TestApprovedChangesReachTheRecordAndCloseOnce(t *testing.T) {
	b := newBoard(t)
	steps := []struct {
		change Change
		record string
	}{
		{Change{Kind: Define, Title: "Hours", Body: "Nine"}, announcement.AnnouncementDefined},
		{Change{Kind: Revise, Title: "Hours", Body: "Ten"}, announcement.AnnouncementRevised},
		{Change{Kind: Retire, Reason: "Closed"}, announcement.AnnouncementRetired},
	}
	var base *Base
	for i, step := range steps {
		approval := b.approve(b.propose(step.change, base))
		b.count(step.record, 0) // An approval alone changes nothing.
		for range 2 {
			b.must(b.execution.handle(t.Context(), approval))
		}
		b.count(step.record, 1)
		b.count(AnnouncementChangeCompleted, i) // Execution never closes its own change.
		record := b.facts(step.record)[0]
		if eventstoretest.OwnID(record.Event) != operation(t, approval) {
			t.Fatal("the record fact did not take the approved operation ID")
		}
		for range 2 {
			b.must(b.completion.handle(t.Context(), record))
		}
		b.count(AnnouncementChangeCompleted, i+1)
		switch step.change.Kind {
		case Define:
			base = &Base{AnnouncementDefinedID: operation(t, approval)}
		case Revise:
			base = &Base{base.AnnouncementDefinedID, operation(t, approval)}
		}
		// A late redelivery of the approval still changes nothing.
		b.must(b.execution.handle(t.Context(), approval))
	}
	b.count(AnnouncementChangeFailed, 0)
}

func TestOvertakenChangeFailsAndNamesTheWitness(t *testing.T) {
	for _, winner := range []string{announcement.AnnouncementRevised, announcement.AnnouncementRetired} {
		t.Run(winner, func(t *testing.T) {
			b := newBoard(t)
			id := b.published()
			slow := b.approve(b.propose(Change{Kind: Revise, Title: "Hours", Body: "Eleven"}, &Base{AnnouncementDefinedID: id}))
			change := Change{Kind: Revise, Title: "Hours", Body: "Ten"}
			if winner == announcement.AnnouncementRetired {
				change = Change{Kind: Retire, Reason: "Closed"}
			}
			fast := b.approve(b.propose(change, &Base{AnnouncementDefinedID: id}))
			b.must(b.execution.handle(t.Context(), fast))
			for range 2 {
				b.must(b.execution.handle(t.Context(), slow))
			}
			b.count(winner, 1)
			b.count(AnnouncementChangeFailed, 1)
			failed, err := DecodeAnnouncementChangeFailedEvent(b.facts(AnnouncementChangeFailed)[0].Event)
			b.must(err)
			if failed.Scopes.AnnouncementRevisedID+failed.Scopes.AnnouncementRetiredID != operation(t, fast) {
				t.Fatalf("wrong witness: %+v", failed.Scopes)
			}
		})
	}
}

func TestFailRefusesAChangeThatCanStillHappenOrDid(t *testing.T) {
	b := newBoard(t)
	proposal := b.propose(Change{Kind: Revise, Title: "Hours", Body: "Ten"}, &Base{AnnouncementDefinedID: b.published()})
	fail := func() error {
		return FailAnnouncementChangeCommandHandler(t.Context(), FailAnnouncementChangeCommand{AnnouncementChangeProposedID: proposal}, b.store, b.store)
	}
	if err := fail(); !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("failed before approval: %v", err)
	}
	approval := b.approve(proposal)
	if err := fail(); !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("failed without a witness: %v", err)
	}
	b.must(b.execution.handle(t.Context(), approval))
	if err := fail(); !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("failed after it was carried out: %v", err)
	}
}

func TestReviewNeedsASecondMemberAndOneDecision(t *testing.T) {
	b := newBoard(t)
	approve := func(id, by string) error {
		return ApproveAnnouncementChangeCommandHandler(t.Context(), ApproveAnnouncementChangeCommand{AnnouncementChangeProposedID: id, ApprovedBy: by}, b.store, b.store)
	}
	reject := func(id, by, reason string) error {
		return RejectAnnouncementChangeCommandHandler(t.Context(), RejectAnnouncementChangeCommand{AnnouncementChangeProposedID: id, RejectedBy: by, Reason: reason}, b.store, b.store)
	}
	expect := func(got, want error) {
		t.Helper()
		if !errors.Is(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	change := Change{Kind: Define, Title: "Hours", Body: "Nine"}
	first, second := b.propose(change, nil), b.propose(change, nil)
	expect(approve(first, b.maker), ErrOwnProposal)
	expect(reject(first, b.maker, "No"), ErrOwnProposal)
	expect(approve(uuidv7.NewString(), b.checker), eventstore.ErrNotFound)

	expect(approve(first, b.checker), nil)
	expect(approve(first, b.checker), nil)
	expect(approve(first, uuidv7.NewString()), ErrAlreadyDecided)
	expect(reject(first, b.checker, "No"), ErrAlreadyDecided)
	b.count(AnnouncementChangeApproved, 1)

	expect(reject(second, b.checker, " No "), nil)
	expect(reject(second, b.checker, "No"), nil)
	expect(reject(second, b.checker, "Other"), ErrAlreadyDecided)
	expect(approve(second, b.checker), ErrAlreadyDecided)
	b.count(AnnouncementChangeRejected, 1)
}

func TestProposalPinsWhatItsAuthorSaw(t *testing.T) {
	b := newBoard(t)
	id := b.published()
	stale := b.propose(Change{Kind: Retire, Reason: "Closed"}, &Base{AnnouncementDefinedID: id})
	revision := uuidv7.NewString()
	b.must(announcement.ReviseAnnouncementCommandHandler(t.Context(), announcement.ReviseAnnouncementCommand{AnnouncementRevisedID: revision, AnnouncementDefinedID: id, Terms: announcement.Terms{Title: "Hours", Body: "Ten"}, RevisedBy: b.maker}, b.store, b.store))

	var moved *announcement.RevisedError
	propose := func(change Change, base *Base) error {
		return ProposeAnnouncementChangeCommandHandler(t.Context(), ProposeAnnouncementChangeCommand{AnnouncementChangeProposedID: uuidv7.NewString(), Change: change, Base: base, ProposedBy: b.maker}, b.store, b.store)
	}
	if err := propose(Change{Kind: Retire, Reason: "Closed"}, &Base{AnnouncementDefinedID: id}); !errors.As(err, &moved) {
		t.Fatalf("proposed against old terms: %v", err)
	}
	if err := ApproveAnnouncementChangeCommandHandler(t.Context(), ApproveAnnouncementChangeCommand{AnnouncementChangeProposedID: stale, ApprovedBy: b.checker}, b.store, b.store); !errors.As(err, &moved) || moved.AnnouncementRevisedID != revision {
		t.Fatalf("approved an outdated proposal: %v", err)
	}
	if err := propose(Change{Kind: Revise, Title: "Hours", Body: "Ten"}, &Base{id, revision}); !errors.Is(err, announcement.ErrUnchanged) {
		t.Fatalf("proposed the current terms: %v", err)
	}
	if err := propose(Change{Kind: Retire, Reason: "Closed"}, nil); err == nil {
		t.Fatal("proposed to retire nothing")
	}
	if err := propose(Change{Kind: Define, Title: "T", Body: "B"}, &Base{AnnouncementDefinedID: id}); err == nil {
		t.Fatal("proposed to define an existing announcement")
	}

	retry := ProposeAnnouncementChangeCommand{AnnouncementChangeProposedID: stale, Change: Change{Kind: Retire, Reason: "Closed"}, Base: &Base{AnnouncementDefinedID: id}, ProposedBy: b.maker}
	b.must(ProposeAnnouncementChangeCommandHandler(t.Context(), retry, b.store, b.store))
	retry.Change.Reason = "Other"
	if err := ProposeAnnouncementChangeCommandHandler(t.Context(), retry, b.store, b.store); !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("proposal reassigned: %v", err)
	}
	b.count(AnnouncementChangeProposed, 1)
}

func TestConcurrentDecisionsKeepOne(t *testing.T) {
	b := newBoard(t)
	id := b.propose(Change{Kind: Define, Title: "Hours", Body: "Nine"}, nil)
	eventstoretest.Race(t, b.store, eventstoretest.Reading(AnnouncementChangeProposed, ProposedIDField),
		func(reader eventstore.LatestRetriever) error {
			return ApproveAnnouncementChangeCommandHandler(t.Context(), ApproveAnnouncementChangeCommand{AnnouncementChangeProposedID: id, ApprovedBy: b.checker}, b.store, reader)
		},
		func(reader eventstore.LatestRetriever) error {
			return RejectAnnouncementChangeCommandHandler(t.Context(), RejectAnnouncementChangeCommand{AnnouncementChangeProposedID: id, RejectedBy: b.checker, Reason: "No"}, b.store, reader)
		})
	if count := len(b.facts(AnnouncementChangeApproved)) + len(b.facts(AnnouncementChangeRejected)); count != 1 {
		t.Fatalf("%d decisions won", count)
	}
}

func TestApprovalConflictsWithARecordChangeInFlight(t *testing.T) {
	b := newBoard(t)
	id := b.published()
	proposal := b.propose(Change{Kind: Retire, Reason: "Closed"}, &Base{AnnouncementDefinedID: id})
	reader := eventstoretest.AfterRead(t, b.store, eventstoretest.Reading(announcement.AnnouncementRevised, announcement.ScopeDefinedIDField), func() {
		b.must(announcement.ReviseAnnouncementCommandHandler(t.Context(), announcement.ReviseAnnouncementCommand{AnnouncementRevisedID: uuidv7.NewString(), AnnouncementDefinedID: id, Terms: announcement.Terms{Title: "Hours", Body: "Ten"}, RevisedBy: b.maker}, b.store, b.store))
	})
	if err := ApproveAnnouncementChangeCommandHandler(t.Context(), ApproveAnnouncementChangeCommand{AnnouncementChangeProposedID: proposal, ApprovedBy: b.checker}, b.store, reader); !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("approved against a stale read: %v", err)
	}
	b.count(AnnouncementChangeApproved, 0)
}

func TestCompletionIgnoresUnproposedChangesAndRefusesForeignFacts(t *testing.T) {
	b := newBoard(t)
	b.published()
	b.must(b.completion.handle(t.Context(), b.facts(announcement.AnnouncementDefined)[0]))
	b.count(AnnouncementChangeCompleted, 0)

	approval := b.approve(b.propose(Change{Kind: Define, Title: "Approved", Body: "Text"}, nil))
	complete := func() error {
		return CompleteAnnouncementChangeCommandHandler(t.Context(), CompleteAnnouncementChangeCommand{RecordEventType: announcement.AnnouncementDefined, RecordEventID: operation(t, approval)}, b.store, b.store)
	}
	if err := complete(); !errors.Is(err, eventstore.ErrNotFound) {
		t.Fatalf("completed without a record fact: %v", err)
	}
	b.must(announcement.DefineAnnouncementCommandHandler(t.Context(), announcement.DefineAnnouncementCommand{AnnouncementDefinedID: operation(t, approval), Terms: announcement.Terms{Title: "Something else", Body: "Text"}, DefinedBy: b.maker}, b.store, b.store))
	if err := complete(); !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("completed by a different fact: %v", err)
	}
}

func TestExecutionReportsStorageFailuresForRetry(t *testing.T) {
	b := newBoard(t)
	approval := b.approve(b.propose(Change{Kind: Define, Title: "Hours", Body: "Nine"}, nil))
	broken := errors.New("disk full")
	b.execution.saver = &eventstoretest.Faults{BoundaryStore: b.store, OnSave: func([]eventstore.DomainEvent) error { return broken }}
	if err := b.execution.handle(t.Context(), approval); !errors.Is(err, broken) {
		t.Fatalf("failure hidden: %v", err)
	}
	b.count(AnnouncementChangeFailed, 0)
	b.execution.saver = b.store
	b.must(b.execution.handle(t.Context(), approval))
	b.count(announcement.AnnouncementDefined, 1)
}

func TestEventContractsRejectOtherShapes(t *testing.T) {
	now := time.Now()
	a, b, c, d := uuidv7.NewString(), uuidv7.NewString(), uuidv7.NewString(), uuidv7.NewString()
	invalid := map[string]error{}
	try := func(name string, build func() (eventstore.DomainEvent, error)) { _, invalid[name] = build() }
	try("reason on define", func() (eventstore.DomainEvent, error) {
		return NewAnnouncementChangeProposedEvent(a, Change{Kind: Define, Title: "T", Body: "B", Reason: "R"}, nil, b, now)
	})
	try("unknown kind", func() (eventstore.DomainEvent, error) {
		return NewAnnouncementChangeProposedEvent(a, Change{Kind: "erase"}, nil, b, now)
	})
	try("retire without base", func() (eventstore.DomainEvent, error) {
		return NewAnnouncementChangeProposedEvent(a, Change{Kind: Retire, Reason: "R"}, nil, b, now)
	})
	try("operation reuses approval ID", func() (eventstore.DomainEvent, error) { return NewAnnouncementChangeApprovedEvent(a, a, b, c, now) })
	try("operation reuses proposal ID", func() (eventstore.DomainEvent, error) { return NewAnnouncementChangeApprovedEvent(a, b, b, c, now) })
	try("blank rejection", func() (eventstore.DomainEvent, error) { return NewAnnouncementChangeRejectedEvent(a, b, " ", c, now) })
	try("completion without record fact", func() (eventstore.DomainEvent, error) {
		return NewAnnouncementChangeCompletedEvent(a, OutcomeScopes{AnnouncementChangeProposedID: b, AnnouncementChangeApprovedID: c}, now)
	})
	try("completion with two record facts", func() (eventstore.DomainEvent, error) {
		return NewAnnouncementChangeCompletedEvent(a, OutcomeScopes{AnnouncementChangeProposedID: b, AnnouncementChangeApprovedID: c, AnnouncementDefinedID: d, AnnouncementRevisedID: a}, now)
	})
	try("failure caused by a definition", func() (eventstore.DomainEvent, error) {
		return NewAnnouncementChangeFailedEvent(a, OutcomeScopes{AnnouncementChangeProposedID: b, AnnouncementChangeApprovedID: c, AnnouncementDefinedID: d}, now)
	})
	for name, err := range invalid {
		if !errors.Is(err, eventstore.ErrInvalidEvent) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
