package announcement

import (
	"context"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandlimits"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// DefineAnnouncementCommand carries everything the fact will say. The caller owns
// the ID, so a retry finds the first outcome.
type DefineAnnouncementCommand struct {
	AnnouncementDefinedID string
	Terms                 Terms
	DefinedBy             string
	Metadata              eventstore.CommandMetadata
}

func DefineAnnouncementCommandHandler(ctx context.Context, command DefineAnnouncementCommand, saver eventstore.SaverV2, retriever eventstore.LatestRetriever) error {
	if err := commandlimits.Assert(command); err != nil {
		return err
	}
	terms, err := NormalizeTerms(command.Terms)
	if err != nil {
		return err
	}
	command.Terms = terms
	model, err := loadDefineAnnouncementContext(ctx, command, retriever)
	if err != nil || model.done {
		return err
	}
	event, err := NewAnnouncementDefinedEvent(command.AnnouncementDefinedID, command.Terms, command.DefinedBy, commandclock.Now(ctx))
	if err != nil {
		return err
	}
	_, err = eventstore.SaveCommandEventsV2(ctx, saver, command.Metadata, []eventstore.DomainEvent{event}, model.consistency)
	return err
}

type defineAnnouncementContext struct {
	done        bool
	consistency []eventstore.ConsistencyObservation
}

func loadDefineAnnouncementContext(ctx context.Context, command DefineAnnouncementCommand, retriever eventstore.LatestRetriever) (*defineAnnouncementContext, error) {
	query := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementDefined}, {Key: DefinedIDField, Value: command.AnnouncementDefinedID}}},
	}}
	latest, err := retriever.GetLatestByCriteria(ctx, query.Criteria)
	if err != nil {
		return nil, err
	}
	model := &defineAnnouncementContext{consistency: []eventstore.ConsistencyObservation{{Query: query, Position: latest.ContextPosition}}}
	receipt := latest.Results[0].Event
	if receipt == nil {
		return model, nil
	}
	value, err := DecodeAnnouncementDefinedEvent(receipt.Event)
	if err != nil {
		return nil, err
	}
	if value.Terms != command.Terms || value.DefinedBy != command.DefinedBy {
		return nil, eventstore.ErrConflict
	}
	model.done = true
	return model, nil
}
