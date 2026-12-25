package announcementchange

import (
	"context"
	"log/slog"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
)

const CompletionEventHandlerName = "announcement_change_completion_event_handler"

// CompletionEventHandler closes a change once the record holds its fact.
type CompletionEventHandler struct {
	*eventstore.GlobalEventHandler
	saver     eventstore.SaverV2
	retriever eventstore.LatestRetriever
}

func NewCompletionEventHandler(subscriber eventstore.Subscriber, checkpointer eventstore.Checkpointer, saver eventstore.SaverV2, retriever eventstore.LatestRetriever, logger *slog.Logger) (*CompletionEventHandler, error) {
	handler := &CompletionEventHandler{saver: saver, retriever: retriever}
	query := eventstore.Query{}
	for _, eventType := range []string{announcement.AnnouncementDefined, announcement.AnnouncementRevised, announcement.AnnouncementRetired} {
		query.Criteria = append(query.Criteria, eventstore.Criterion{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: eventType}}})
	}
	global, err := eventstore.NewGlobalEventHandler(eventstore.GlobalEventHandlerConfig{
		Subscriber: subscriber, Checkpointer: checkpointer, Name: CompletionEventHandlerName, Logger: logger, MaxBatchRetries: -1,
		Query: query, HandleEvents: eventstore.HandleEach(handler.handle),
	})
	handler.GlobalEventHandler = global
	return handler, err
}

func (h *CompletionEventHandler) handle(ctx context.Context, resolved eventstore.ResolvedEvent) error {
	id, _ := resolved.Event.Data[eventstore.OwnIDField(resolved.Event.EventType)].(string)
	return CompleteAnnouncementChangeCommandHandler(ctx, CompleteAnnouncementChangeCommand{
		RecordEventType: resolved.Event.EventType, RecordEventID: id,
		Metadata: eventstore.EventHandlerCommandMetadata(CompletionEventHandlerName, resolved),
	}, h.saver, h.retriever)
}
