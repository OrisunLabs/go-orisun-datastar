package announcementchange

import (
	"context"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandlimits"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
)

// ProposeAnnouncementChangeCommand asks for a change. The caller owns the
// proposal's ID, so a retry finds the first outcome.
type ProposeAnnouncementChangeCommand struct {
	AnnouncementChangeProposedID string
	Change                       Change
	// Base is what the proposer saw, nil for a new announcement.
	Base       *Base
	ProposedBy string
	Metadata   eventstore.CommandMetadata
}

func ProposeAnnouncementChangeCommandHandler(ctx context.Context, command ProposeAnnouncementChangeCommand, saver eventstore.SaverV2, retriever eventstore.LatestRetriever) error {
	if err := commandlimits.Assert(command); err != nil {
		return err
	}
	change, err := NormalizeChange(command.Change)
	if err != nil {
		return err
	}
	command.Change = change
	model, err := loadProposeAnnouncementChangeContext(ctx, command, retriever)
	if err != nil || model.done {
		return err
	}
	event, err := NewAnnouncementChangeProposedEvent(command.AnnouncementChangeProposedID, command.Change, command.Base, command.ProposedBy, commandclock.Now(ctx))
	if err != nil {
		return err
	}
	_, err = eventstore.SaveCommandEventsV2(ctx, saver, command.Metadata, []eventstore.DomainEvent{event}, model.consistency)
	return err
}

type proposeAnnouncementChangeContext struct {
	done        bool
	consistency []eventstore.ConsistencyObservation
}

func loadProposeAnnouncementChangeContext(ctx context.Context, command ProposeAnnouncementChangeCommand, retriever eventstore.LatestRetriever) (*proposeAnnouncementChangeContext, error) {
	if err := validateBase(command.Change.Kind, command.Base); err != nil {
		return nil, err
	}
	query := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeProposed}, {Key: ProposedIDField, Value: command.AnnouncementChangeProposedID}}},
	}}
	if command.Base != nil {
		id := command.Base.AnnouncementDefinedID
		query.Criteria = append(query.Criteria,
			eventstore.Criterion{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementDefined}, {Key: announcement.DefinedIDField, Value: id}}},
			eventstore.Criterion{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementRevised}, {Key: announcement.ScopeDefinedIDField, Value: id}}},
			eventstore.Criterion{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementRetired}, {Key: announcement.ScopeDefinedIDField, Value: id}}},
		)
	}
	latest, err := retriever.GetLatestByCriteria(ctx, query.Criteria)
	if err != nil {
		return nil, err
	}
	model := &proposeAnnouncementChangeContext{consistency: []eventstore.ConsistencyObservation{{Query: query, Position: latest.ContextPosition}}}
	if receipt := latest.Results[0].Event; receipt != nil {
		value, err := DecodeAnnouncementChangeProposedEvent(receipt.Event)
		if err != nil {
			return nil, err
		}
		sameBase := value.Scopes == nil && command.Base == nil || value.Scopes != nil && command.Base != nil && *value.Scopes == *command.Base
		if value.Change != command.Change || !sameBase || value.ProposedBy != command.ProposedBy {
			return nil, eventstore.ErrConflict
		}
		model.done = true
		return model, nil
	}
	if command.Base == nil {
		return model, nil
	}
	state, err := announcement.Fold(command.Base.AnnouncementDefinedID, eventstore.EventsFromLatest(latest.Results[1:]))
	if err != nil {
		return nil, err
	}
	if err := state.RequireCurrent(command.Base.AnnouncementRevisedID); err != nil {
		return nil, err
	}
	if command.Change.Kind == Revise && state.Terms == command.Change.Terms() {
		return nil, announcement.ErrUnchanged
	}
	return model, nil
}
