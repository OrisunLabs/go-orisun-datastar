package announcementchange

import (
	"context"
	"log/slog"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
)

const ReadModelEventHandlerName = "announcement_change_read_model_event_handler"

func NewReadModelEventHandler(subscriber eventstore.Subscriber, checkpointer eventstore.Checkpointer, repository ProjectionRepository, publisher eventstore.Publisher, logger *slog.Logger) (*eventstore.GlobalEventHandler, error) {
	query := eventstore.Query{}
	for _, eventType := range []string{AnnouncementChangeProposed, AnnouncementChangeApproved, AnnouncementChangeRejected, AnnouncementChangeCompleted, AnnouncementChangeFailed} {
		query.Criteria = append(query.Criteria, eventstore.Criterion{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: eventType}}})
	}
	return eventstore.NewGlobalEventHandler(eventstore.GlobalEventHandlerConfig{
		Subscriber: subscriber, Checkpointer: checkpointer, Name: ReadModelEventHandlerName, Query: query, Logger: logger, MaxBatchRetries: -1,
		HandleEvents: func(ctx context.Context, events []eventstore.ResolvedEvent) error {
			if err := ProjectBatch(ctx, events, repository); err != nil {
				return err
			}
			return publisher.Publish(ctx, announcement.Channel, map[string]string{})
		},
	})
}
