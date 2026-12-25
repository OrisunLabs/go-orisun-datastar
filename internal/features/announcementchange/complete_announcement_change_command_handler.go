package announcementchange

import (
	"context"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandlimits"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

// CompleteAnnouncementChangeCommand closes the change that a stored record fact
// carried out. It reads that fact, so it never trusts the reaction's word.
type CompleteAnnouncementChangeCommand struct {
	// RecordEventType and RecordEventID name the announcement fact.
	RecordEventType string
	RecordEventID   string
	Metadata        eventstore.CommandMetadata
}

func CompleteAnnouncementChangeCommandHandler(ctx context.Context, command CompleteAnnouncementChangeCommand, saver eventstore.SaverV2, retriever eventstore.LatestRetriever) error {
	if err := commandlimits.Assert(command); err != nil {
		return err
	}
	model, err := loadCompleteAnnouncementChangeContext(ctx, command, retriever)
	if err != nil || model.done {
		return err
	}
	event, err := NewAnnouncementChangeCompletedEvent(uuidv7.NewString(), model.scopes, commandclock.Now(ctx))
	if err != nil {
		return err
	}
	_, err = eventstore.SaveCommandEventsV2(ctx, saver, command.Metadata, []eventstore.DomainEvent{event}, model.consistency)
	return err
}

type completeAnnouncementChangeContext struct {
	done        bool
	scopes      OutcomeScopes
	consistency []eventstore.ConsistencyObservation
}

func loadCompleteAnnouncementChangeContext(ctx context.Context, command CompleteAnnouncementChangeCommand, retriever eventstore.LatestRetriever) (*completeAnnouncementChangeContext, error) {
	first := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeApproved}, {Key: OperationIDField, Value: command.RecordEventID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: command.RecordEventType}, {Key: eventstore.OwnIDField(command.RecordEventType), Value: command.RecordEventID}}},
	}}
	latest, err := retriever.GetLatestByCriteria(ctx, first.Criteria)
	if err != nil {
		return nil, err
	}
	model := &completeAnnouncementChangeContext{consistency: []eventstore.ConsistencyObservation{{Query: first, Position: latest.ContextPosition}}}
	authorized, fact := latest.Results[0].Event, latest.Results[1].Event
	if fact == nil {
		return nil, eventstore.ErrNotFound
	}
	if authorized == nil {
		// The record was changed without a proposal. There is nothing to close.
		model.done = true
		return model, nil
	}
	approval, err := DecodeAnnouncementChangeApprovedEvent(authorized.Event)
	if err != nil {
		return nil, err
	}

	id := approval.Scopes.AnnouncementChangeProposedID
	second := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeProposed}, {Key: ProposedIDField, Value: id}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeApproved}, {Key: ScopeProposedIDField, Value: id}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeCompleted}, {Key: ScopeProposedIDField, Value: id}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeFailed}, {Key: ScopeProposedIDField, Value: id}}},
	}}
	latest, err = retriever.GetLatestByCriteria(ctx, second.Criteria)
	if err != nil {
		return nil, err
	}
	model.consistency = append(model.consistency, eventstore.ConsistencyObservation{Query: second, Position: latest.ContextPosition})
	state, err := foldReview(id, eventstore.EventsFromLatest(latest.Results))
	if err != nil {
		return nil, err
	}
	switch {
	case state.completed:
		model.done = true
		return model, nil
	case state.failed || !fact.Position.After(authorized.Position):
		return nil, eventstore.ErrConflict
	}
	model.scopes, err = carriedOut(state.proposal, fact.Event)
	model.scopes.AnnouncementChangeProposedID = id
	model.scopes.AnnouncementChangeApprovedID = approval.AnnouncementChangeApprovedID
	return model, err
}

// carriedOut names the record fact, provided it says exactly what was proposed.
func carriedOut(proposal AnnouncementChangeProposedEvent, fact eventstore.DomainEvent) (OutcomeScopes, error) {
	var scopes OutcomeScopes
	var same bool
	switch fact.EventType {
	case announcement.AnnouncementDefined:
		value, err := announcement.DecodeAnnouncementDefinedEvent(fact)
		if err != nil {
			return scopes, err
		}
		scopes.AnnouncementDefinedID = value.AnnouncementDefinedID
		same = proposal.Change.Kind == Define && value.Terms == proposal.Change.Terms() && value.DefinedBy == proposal.ProposedBy
	case announcement.AnnouncementRevised:
		value, err := announcement.DecodeAnnouncementRevisedEvent(fact)
		if err != nil {
			return scopes, err
		}
		scopes.AnnouncementRevisedID = value.AnnouncementRevisedID
		same = proposal.Change.Kind == Revise && value.Terms == proposal.Change.Terms() && value.RevisedBy == proposal.ProposedBy &&
			Base(value.Scopes) == *proposal.Scopes
	case announcement.AnnouncementRetired:
		value, err := announcement.DecodeAnnouncementRetiredEvent(fact)
		if err != nil {
			return scopes, err
		}
		scopes.AnnouncementRetiredID = value.AnnouncementRetiredID
		same = proposal.Change.Kind == Retire && value.Reason == proposal.Change.Reason && value.RetiredBy == proposal.ProposedBy &&
			value.Scopes.AnnouncementDefinedID == proposal.Scopes.AnnouncementDefinedID
	}
	if !same {
		return scopes, eventstore.ErrConflict
	}
	return scopes, nil
}
