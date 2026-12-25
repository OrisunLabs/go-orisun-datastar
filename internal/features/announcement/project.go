package announcement

import (
	"context"
	"fmt"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// Announcement is one row of the read model. Retired ones stay, with RetiredAt.
type Announcement struct {
	ID, Title, Body, RevisionID, DefinedBy string
	DefinedAt, UpdatedAt                   time.Time
	RetiredAt                              *time.Time
	Position                               eventstore.Position
}

// ProjectionRepository runs a batch in one transaction.
type ProjectionRepository interface {
	WithinTransaction(context.Context, func(ProjectionTransaction) error) error
}

type ProjectionTransaction interface {
	Processed(context.Context, eventstore.Position) (bool, error)
	// Load returns nil when the announcement has no row yet.
	Load(ctx context.Context, id string) (*Announcement, error)
	// Save stores the row together with the occurrence that led to it.
	Save(ctx context.Context, row Announcement, eventType string) error
}

// ProjectBatch folds an ordered batch into the read model, all or nothing.
func ProjectBatch(ctx context.Context, events []eventstore.ResolvedEvent, repository ProjectionRepository) error {
	return repository.WithinTransaction(ctx, func(tx ProjectionTransaction) error {
		for _, event := range events {
			processed, err := tx.Processed(ctx, event.Position)
			if err != nil {
				return err
			}
			if processed {
				continue
			}
			next, err := apply(ctx, tx, event)
			if err != nil {
				return err
			}
			if err := tx.Save(ctx, next, event.Event.EventType); err != nil {
				return err
			}
		}
		return nil
	})
}

func apply(ctx context.Context, tx ProjectionTransaction, event eventstore.ResolvedEvent) (Announcement, error) {
	standing := func(id string) (Announcement, error) {
		row, err := tx.Load(ctx, id)
		if err != nil {
			return Announcement{}, err
		}
		if row == nil || row.RetiredAt != nil || !event.Position.After(row.Position) {
			return Announcement{}, fmt.Errorf("%w: announcement facts are out of order", eventstore.ErrInvalidEvent)
		}
		row.Position = event.Position
		return *row, nil
	}
	switch event.Event.EventType {
	case AnnouncementDefined:
		value, err := DecodeAnnouncementDefinedEvent(event.Event)
		if err != nil {
			return Announcement{}, err
		}
		at, err := eventstore.ParseInstant(value.DefinedAt)
		return Announcement{ID: value.AnnouncementDefinedID, Title: value.Title, Body: value.Body, DefinedBy: value.DefinedBy, DefinedAt: at, UpdatedAt: at, Position: event.Position}, err
	case AnnouncementRevised:
		value, err := DecodeAnnouncementRevisedEvent(event.Event)
		if err != nil {
			return Announcement{}, err
		}
		row, err := standing(value.Scopes.AnnouncementDefinedID)
		if err != nil {
			return Announcement{}, err
		}
		row.Title, row.Body, row.RevisionID = value.Title, value.Body, value.AnnouncementRevisedID
		row.UpdatedAt, err = eventstore.ParseInstant(value.RevisedAt)
		return row, err
	case AnnouncementRetired:
		value, err := DecodeAnnouncementRetiredEvent(event.Event)
		if err != nil {
			return Announcement{}, err
		}
		row, err := standing(value.Scopes.AnnouncementDefinedID)
		if err != nil {
			return Announcement{}, err
		}
		at, err := eventstore.ParseInstant(value.RetiredAt)
		row.UpdatedAt, row.RetiredAt = at, &at
		return row, err
	}
	return Announcement{}, fmt.Errorf("%w: %s is not an announcement fact", eventstore.ErrInvalidEvent, event.Event.EventType)
}
