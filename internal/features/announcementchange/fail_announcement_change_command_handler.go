package announcementchange

import (
	"context"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandlimits"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

// FailAnnouncementChangeCommand closes an approved change that can no longer be
// carried out, because another change reached the announcement first.
type FailAnnouncementChangeCommand struct {
	AnnouncementChangeProposedID string
	Metadata                     eventstore.CommandMetadata
}

func FailAnnouncementChangeCommandHandler(ctx context.Context, command FailAnnouncementChangeCommand, saver eventstore.SaverV2, retriever eventstore.LatestRetriever) error {
	if err := commandlimits.Assert(command); err != nil {
		return err
	}
	model, err := loadFailAnnouncementChangeContext(ctx, command, retriever)
	if err != nil || model.done {
		return err
	}
	event, err := NewAnnouncementChangeFailedEvent(uuidv7.NewString(), model.scopes, commandclock.Now(ctx))
	if err != nil {
		return err
	}
	_, err = eventstore.SaveCommandEventsV2(ctx, saver, command.Metadata, []eventstore.DomainEvent{event}, model.consistency)
	return err
}

type failAnnouncementChangeContext struct {
	done        bool
	scopes      OutcomeScopes
	consistency []eventstore.ConsistencyObservation
}

func loadFailAnnouncementChangeContext(ctx context.Context, command FailAnnouncementChangeCommand, retriever eventstore.LatestRetriever) (*failAnnouncementChangeContext, error) {
	id := command.AnnouncementChangeProposedID
	query := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeProposed}, {Key: ProposedIDField, Value: id}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeApproved}, {Key: ScopeProposedIDField, Value: id}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeCompleted}, {Key: ScopeProposedIDField, Value: id}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeFailed}, {Key: ScopeProposedIDField, Value: id}}},
	}}
	latest, err := retriever.GetLatestByCriteria(ctx, query.Criteria)
	if err != nil {
		return nil, err
	}
	model := &failAnnouncementChangeContext{consistency: []eventstore.ConsistencyObservation{{Query: query, Position: latest.ContextPosition}}}
	state, err := foldReview(id, eventstore.EventsFromLatest(latest.Results))
	if err != nil {
		return nil, err
	}
	base := state.proposal.Scopes
	switch {
	case state.failed:
		model.done = true
		return model, nil
	case state.approval == nil || state.completed || base == nil:
		return nil, eventstore.ErrConflict
	}

	record := eventstore.Query{Criteria: []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementRevised}, {Key: announcement.RevisedIDField, Value: state.approval.OperationID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementRetired}, {Key: announcement.RetiredIDField, Value: state.approval.OperationID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementDefined}, {Key: announcement.DefinedIDField, Value: base.AnnouncementDefinedID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementRevised}, {Key: announcement.ScopeDefinedIDField, Value: base.AnnouncementDefinedID}}},
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: announcement.AnnouncementRetired}, {Key: announcement.ScopeDefinedIDField, Value: base.AnnouncementDefinedID}}},
	}}
	latest, err = retriever.GetLatestByCriteria(ctx, record.Criteria)
	if err != nil {
		return nil, err
	}
	model.consistency = append(model.consistency, eventstore.ConsistencyObservation{Query: record, Position: latest.ContextPosition})
	if latest.Results[0].Event != nil || latest.Results[1].Event != nil {
		return nil, eventstore.ErrConflict // It was carried out after all.
	}
	standing, err := announcement.Fold(base.AnnouncementDefinedID, eventstore.EventsFromLatest(latest.Results[2:]))
	if err != nil {
		return nil, err
	}
	model.scopes = OutcomeScopes{AnnouncementChangeProposedID: id, AnnouncementChangeApprovedID: state.approval.AnnouncementChangeApprovedID}
	switch {
	case standing.RetiredID != "":
		model.scopes.AnnouncementRetiredID = standing.RetiredID
	case standing.RevisionID != base.AnnouncementRevisedID:
		model.scopes.AnnouncementRevisedID = standing.RevisionID
	default:
		return nil, eventstore.ErrConflict // Nothing stands in its way.
	}
	return model, nil
}
