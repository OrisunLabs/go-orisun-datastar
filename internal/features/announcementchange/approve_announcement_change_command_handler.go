package announcementchange

import (
	"context"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandlimits"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

// ApproveAnnouncementChangeCommand authorizes a proposal. It does not change the
// announcement: a reaction carries the approval out.
type ApproveAnnouncementChangeCommand struct {
	AnnouncementChangeProposedID string
	ApprovedBy                   string
	Metadata                     eventstore.CommandMetadata
}

func ApproveAnnouncementChangeCommandHandler(ctx context.Context, command ApproveAnnouncementChangeCommand, saver eventstore.SaverV2, retriever eventstore.LatestRetriever) error {
	if err := commandlimits.Assert(command); err != nil {
		return err
	}
	model, err := loadApproveAnnouncementChangeContext(ctx, command, retriever)
	if err != nil || model.done {
		return err
	}
	event, err := NewAnnouncementChangeApprovedEvent(uuidv7.NewString(), uuidv7.NewString(), command.AnnouncementChangeProposedID, command.ApprovedBy, commandclock.Now(ctx))
	if err != nil {
		return err
	}
	_, err = eventstore.SaveCommandEventsV2(ctx, saver, command.Metadata, []eventstore.DomainEvent{event}, model.consistency)
	return err
}

type approveAnnouncementChangeContext struct {
	done        bool
	consistency []eventstore.ConsistencyObservation
}

func loadApproveAnnouncementChangeContext(ctx context.Context, command ApproveAnnouncementChangeCommand, retriever eventstore.LatestRetriever) (*approveAnnouncementChangeContext, error) {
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
	model := &approveAnnouncementChangeContext{consistency: []eventstore.ConsistencyObservation{{Query: query, Position: latest.ContextPosition}}}
	state, err := foldReview(id, eventstore.EventsFromLatest(latest.Results))
	if err != nil {
		return nil, err
	}
	switch {
	case state.proposal.ProposedBy == command.ApprovedBy:
		return nil, ErrOwnProposal
	case state.approval != nil && state.approval.ApprovedBy == command.ApprovedBy:
		model.done = true
		return model, nil
	case state.approval != nil || state.rejection != nil:
		return nil, ErrAlreadyDecided
	}
	base := state.proposal.Scopes
	if base == nil {
		return model, nil
	}
	// Approving a change to terms that are gone would only make it fail later.
	record := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementDefined}, {Key: announcement.DefinedIDField, Value: base.AnnouncementDefinedID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementRevised}, {Key: announcement.ScopeDefinedIDField, Value: base.AnnouncementDefinedID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementRetired}, {Key: announcement.ScopeDefinedIDField, Value: base.AnnouncementDefinedID}}},
	}}
	current, err := retriever.GetLatestByCriteria(ctx, record.Criteria)
	if err != nil {
		return nil, err
	}
	model.consistency = append(model.consistency, eventstore.ConsistencyObservation{Query: record, Position: current.ContextPosition})
	standing, err := announcement.Fold(base.AnnouncementDefinedID, eventstore.EventsFromLatest(current.Results))
	if err != nil {
		return nil, err
	}
	return model, standing.RequireCurrent(base.AnnouncementRevisedID)
}
