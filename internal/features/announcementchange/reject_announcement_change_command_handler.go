package announcementchange

import (
	"context"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandlimits"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

// RejectAnnouncementChangeCommand ends a proposal and tells its author why.
type RejectAnnouncementChangeCommand struct {
	AnnouncementChangeProposedID string
	Reason                       string
	RejectedBy                   string
	Metadata                     eventstore.CommandMetadata
}

func RejectAnnouncementChangeCommandHandler(ctx context.Context, command RejectAnnouncementChangeCommand, saver eventstore.SaverV2, retriever eventstore.LatestRetriever) error {
	if err := commandlimits.Assert(command); err != nil {
		return err
	}
	reason, err := announcement.NormalizeText("reason", command.Reason, announcement.MaxReason)
	if err != nil {
		return err
	}
	command.Reason = reason
	model, err := loadRejectAnnouncementChangeContext(ctx, command, retriever)
	if err != nil || model.done {
		return err
	}
	event, err := NewAnnouncementChangeRejectedEvent(uuidv7.NewString(), command.AnnouncementChangeProposedID, command.Reason, command.RejectedBy, commandclock.Now(ctx))
	if err != nil {
		return err
	}
	_, err = eventstore.SaveCommandEventsV2(ctx, saver, command.Metadata, []eventstore.DomainEvent{event}, model.consistency)
	return err
}

type rejectAnnouncementChangeContext struct {
	done        bool
	consistency []eventstore.ConsistencyObservation
}

func loadRejectAnnouncementChangeContext(ctx context.Context, command RejectAnnouncementChangeCommand, retriever eventstore.LatestRetriever) (*rejectAnnouncementChangeContext, error) {
	id := command.AnnouncementChangeProposedID
	query := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeProposed}, {Key: ProposedIDField, Value: id}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeApproved}, {Key: ScopeProposedIDField, Value: id}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeRejected}, {Key: ScopeProposedIDField, Value: id}}},
	}}
	latest, err := retriever.GetLatestByCriteria(ctx, query.Criteria)
	if err != nil {
		return nil, err
	}
	model := &rejectAnnouncementChangeContext{consistency: []eventstore.ConsistencyObservation{{Query: query, Position: latest.ContextPosition}}}
	state, err := foldReview(id, eventstore.EventsFromLatest(latest.Results))
	if err != nil {
		return nil, err
	}
	switch {
	case state.proposal.ProposedBy == command.RejectedBy:
		return nil, ErrOwnProposal
	case state.rejection != nil && state.rejection.RejectedBy == command.RejectedBy && state.rejection.Reason == command.Reason:
		model.done = true
	case state.approval != nil || state.rejection != nil:
		return nil, ErrAlreadyDecided
	}
	return model, nil
}
