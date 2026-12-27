package announcementchange

import (
	"context"
	"errors"
	"log/slog"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
)

const ExecutionEventHandlerName = "announcement_change_execution_event_handler"

// ExecutionEventHandler carries approved changes out on the record. It never
// closes a successful one: CompletionEventHandler does, from the stored fact.
type ExecutionEventHandler struct {
	*eventstore.GlobalEventHandler
	saver     eventstore.SaverV2
	retriever eventstore.LatestRetriever
}

func NewExecutionEventHandler(subscriber eventstore.Subscriber, checkpointer eventstore.Checkpointer, saver eventstore.SaverV2, retriever eventstore.LatestRetriever, logger *slog.Logger) (*ExecutionEventHandler, error) {
	handler := &ExecutionEventHandler{saver: saver, retriever: retriever}
	global, err := eventstore.NewGlobalEventHandler(eventstore.GlobalEventHandlerConfig{
		Subscriber: subscriber, Checkpointer: checkpointer, Name: ExecutionEventHandlerName, Logger: logger, MaxBatchRetries: -1,
		Query:        eventstore.Query{Criteria: []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeApproved}}}}},
		HandleEvents: eventstore.HandleEach(handler.handle),
	})
	handler.GlobalEventHandler = global
	return handler, err
}

func (h *ExecutionEventHandler) handle(ctx context.Context, resolved eventstore.ResolvedEvent) error {
	approval, err := DecodeAnnouncementChangeApprovedEvent(resolved.Event)
	if err != nil {
		return err
	}
	proposal, err := h.proposal(ctx, approval.Scopes.AnnouncementChangeProposedID)
	if err != nil {
		return err
	}
	metadata := eventstore.EventHandlerCommandMetadata(ExecutionEventHandlerName, resolved)
	change, base := proposal.Change, proposal.Scopes
	// The record commands get complete input and never see the proposal.
	switch change.Kind {
	case Define:
		err = announcement.DefineAnnouncementCommandHandler(ctx, announcement.DefineAnnouncementCommand{
			AnnouncementDefinedID: approval.OperationID, Terms: change.Terms(), DefinedBy: proposal.ProposedBy, Metadata: metadata,
		}, h.saver, h.retriever)
	case Revise:
		err = announcement.ReviseAnnouncementCommandHandler(ctx, announcement.ReviseAnnouncementCommand{
			AnnouncementRevisedID: approval.OperationID, AnnouncementDefinedID: base.AnnouncementDefinedID, BaseRevisionID: base.AnnouncementRevisedID,
			Terms: change.Terms(), RevisedBy: proposal.ProposedBy, Metadata: metadata,
		}, h.saver, h.retriever)
	case Retire:
		err = announcement.RetireAnnouncementCommandHandler(ctx, announcement.RetireAnnouncementCommand{
			AnnouncementRetiredID: approval.OperationID, AnnouncementDefinedID: base.AnnouncementDefinedID, BaseRevisionID: base.AnnouncementRevisedID,
			Reason: change.Reason, RetiredBy: proposal.ProposedBy, Metadata: metadata,
		}, h.saver, h.retriever)
	default:
		return eventstore.ErrInvalidEvent
	}
	var revised *announcement.RevisedError
	var retired *announcement.RetiredError
	if errors.As(err, &revised) || errors.As(err, &retired) {
		return FailAnnouncementChangeCommandHandler(ctx, FailAnnouncementChangeCommand{
			AnnouncementChangeProposedID: proposal.AnnouncementChangeProposedID, Metadata: metadata,
		}, h.saver, h.retriever)
	}
	return err
}

func (h *ExecutionEventHandler) proposal(ctx context.Context, id string) (AnnouncementChangeProposedEvent, error) {
	latest, err := h.retriever.GetLatestByCriteria(ctx, []eventstore.Criterion{
		{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: AnnouncementChangeProposed}, {Key: ProposedIDField, Value: id}}},
	})
	if err != nil {
		return AnnouncementChangeProposedEvent{}, err
	}
	if latest.Results[0].Event == nil {
		return AnnouncementChangeProposedEvent{}, eventstore.ErrNotFound
	}
	return DecodeAnnouncementChangeProposedEvent(latest.Results[0].Event.Event)
}
