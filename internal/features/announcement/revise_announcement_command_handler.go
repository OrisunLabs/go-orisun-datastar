package announcement

import (
	"context"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandlimits"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// ReviseAnnouncementCommand replaces all terms of an announcement.
type ReviseAnnouncementCommand struct {
	AnnouncementRevisedID string
	AnnouncementDefinedID string
	// BaseRevisionID is the revision the author saw, empty for the first terms.
	BaseRevisionID string
	Terms          Terms
	RevisedBy      string
	Metadata       eventstore.CommandMetadata
}

// ReviseAnnouncementCommandHandler returns a RevisedError or RetiredError when the
// announcement no longer stands as the author saw it.
func ReviseAnnouncementCommandHandler(ctx context.Context, command ReviseAnnouncementCommand, saver eventstore.SaverV2, retriever eventstore.LatestRetriever) error {
	if err := commandlimits.Assert(command); err != nil {
		return err
	}
	terms, err := NormalizeTerms(command.Terms)
	if err != nil {
		return err
	}
	command.Terms = terms
	model, err := loadReviseAnnouncementContext(ctx, command, retriever)
	if err != nil || model.done {
		return err
	}
	event, err := NewAnnouncementRevisedEvent(command.AnnouncementRevisedID, command.AnnouncementDefinedID, command.BaseRevisionID, command.Terms, command.RevisedBy, commandclock.Now(ctx))
	if err != nil {
		return err
	}
	_, err = eventstore.SaveCommandEventsV2(ctx, saver, command.Metadata, []eventstore.DomainEvent{event}, model.consistency)
	return err
}

type reviseAnnouncementContext struct {
	done        bool
	consistency []eventstore.ConsistencyObservation
}

func loadReviseAnnouncementContext(ctx context.Context, command ReviseAnnouncementCommand, retriever eventstore.LatestRetriever) (*reviseAnnouncementContext, error) {
	query := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementRevised}, {Key: RevisedIDField, Value: command.AnnouncementRevisedID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementDefined}, {Key: DefinedIDField, Value: command.AnnouncementDefinedID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementRevised}, {Key: ScopeDefinedIDField, Value: command.AnnouncementDefinedID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementRetired}, {Key: ScopeDefinedIDField, Value: command.AnnouncementDefinedID}}},
	}}
	latest, err := retriever.GetLatestByCriteria(ctx, query.Criteria)
	if err != nil {
		return nil, err
	}
	model := &reviseAnnouncementContext{consistency: []eventstore.ConsistencyObservation{{Query: query, Position: latest.ContextPosition}}}
	// A retry finds its own fact, whatever happened to the announcement since.
	if receipt := latest.Results[0].Event; receipt != nil {
		value, err := DecodeAnnouncementRevisedEvent(receipt.Event)
		if err != nil {
			return nil, err
		}
		if value.Scopes.AnnouncementDefinedID != command.AnnouncementDefinedID || value.Scopes.AnnouncementRevisedID != command.BaseRevisionID || value.Terms != command.Terms || value.RevisedBy != command.RevisedBy {
			return nil, eventstore.ErrConflict
		}
		model.done = true
		return model, nil
	}
	state, err := Fold(command.AnnouncementDefinedID, eventstore.EventsFromLatest(latest.Results[1:]))
	if err != nil {
		return nil, err
	}
	if err := state.RequireCurrent(command.BaseRevisionID); err != nil {
		return nil, err
	}
	if state.Terms == command.Terms {
		return nil, ErrUnchanged
	}
	return model, nil
}
