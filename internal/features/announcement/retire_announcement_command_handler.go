package announcement

import (
	"context"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandlimits"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// RetireAnnouncementCommand withdraws an announcement for good.
type RetireAnnouncementCommand struct {
	AnnouncementRetiredID string
	AnnouncementDefinedID string
	// BaseRevisionID is the revision the author saw, empty for the first terms.
	BaseRevisionID string
	Reason         string
	RetiredBy      string
	Metadata       eventstore.CommandMetadata
}

// RetireAnnouncementCommandHandler returns a RevisedError or RetiredError when the
// announcement no longer stands as the author saw it.
func RetireAnnouncementCommandHandler(ctx context.Context, command RetireAnnouncementCommand, saver eventstore.SaverV2, retriever eventstore.LatestRetriever) error {
	if err := commandlimits.Assert(command); err != nil {
		return err
	}
	reason, err := NormalizeText("reason", command.Reason, MaxReason)
	if err != nil {
		return err
	}
	command.Reason = reason
	model, err := loadRetireAnnouncementContext(ctx, command, retriever)
	if err != nil || model.done {
		return err
	}
	event, err := NewAnnouncementRetiredEvent(command.AnnouncementRetiredID, command.AnnouncementDefinedID, command.Reason, command.RetiredBy, commandclock.Now(ctx))
	if err != nil {
		return err
	}
	_, err = eventstore.SaveCommandEventsV2(ctx, saver, command.Metadata, []eventstore.DomainEvent{event}, model.consistency)
	return err
}

type retireAnnouncementContext struct {
	done        bool
	consistency []eventstore.ConsistencyObservation
}

func loadRetireAnnouncementContext(ctx context.Context, command RetireAnnouncementCommand, retriever eventstore.LatestRetriever) (*retireAnnouncementContext, error) {
	query := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementRetired}, {Key: RetiredIDField, Value: command.AnnouncementRetiredID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementDefined}, {Key: DefinedIDField, Value: command.AnnouncementDefinedID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementRevised}, {Key: ScopeDefinedIDField, Value: command.AnnouncementDefinedID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementRetired}, {Key: ScopeDefinedIDField, Value: command.AnnouncementDefinedID}}},
	}}
	latest, err := retriever.GetLatestByCriteria(ctx, query.Criteria)
	if err != nil {
		return nil, err
	}
	model := &retireAnnouncementContext{consistency: []eventstore.ConsistencyObservation{{Query: query, Position: latest.ContextPosition}}}
	// A retry finds its own fact, whatever happened to the announcement since.
	if receipt := latest.Results[0].Event; receipt != nil {
		value, err := DecodeAnnouncementRetiredEvent(receipt.Event)
		if err != nil {
			return nil, err
		}
		if value.Scopes.AnnouncementDefinedID != command.AnnouncementDefinedID || value.Reason != command.Reason || value.RetiredBy != command.RetiredBy {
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

	return model, nil
}
