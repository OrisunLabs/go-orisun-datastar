package announcementchange

import (
	"context"
	"fmt"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// Decision is who decided on a proposal, and when.
type Decision struct {
	By string
	At time.Time
}

// Status is how far a proposal got. The database derives it from the facts.
type Status string

const (
	Waiting   Status = "waiting"
	Approved  Status = "approved"
	Rejected  Status = "rejected"
	Completed Status = "completed"
	Failed    Status = "failed"
)

// Item is one row of the read model: a proposal and what became of it.
type Item struct {
	ID string
	// Status is set on rows that were read, and ignored when saving.
	Status     Status
	Change     Change
	Base       *Base
	ProposedBy string
	ProposedAt time.Time
	Approval   *Decision
	Rejection  *Decision
	// RejectionReason is set together with Rejection.
	RejectionReason string
	CompletedAt     *time.Time
	FailedAt        *time.Time
	Position        eventstore.Position
}

// ProjectionRepository runs a batch in one transaction.
type ProjectionRepository interface {
	WithinTransaction(context.Context, func(ProjectionTransaction) error) error
}

type ProjectionTransaction interface {
	Processed(context.Context, eventstore.Position) (bool, error)
	// Load returns nil when the proposal has no row yet.
	Load(ctx context.Context, id string) (*Item, error)
	// Save stores the row together with the occurrence that led to it.
	Save(ctx context.Context, row Item, eventType string) error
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

func apply(ctx context.Context, tx ProjectionTransaction, event eventstore.ResolvedEvent) (Item, error) {
	// load returns the proposal, provided it is (or is not yet) approved.
	load := func(id string, approved bool) (Item, error) {
		row, err := tx.Load(ctx, id)
		if err != nil {
			return Item{}, err
		}
		if row == nil || (row.Approval != nil) != approved || row.Rejection != nil || row.CompletedAt != nil || row.FailedAt != nil || !event.Position.After(row.Position) {
			return Item{}, fmt.Errorf("%w: change facts are out of order", eventstore.ErrInvalidEvent)
		}
		row.Position = event.Position
		return *row, nil
	}
	switch event.Event.EventType {
	case AnnouncementChangeProposed:
		value, err := DecodeAnnouncementChangeProposedEvent(event.Event)
		if err != nil {
			return Item{}, err
		}
		at, err := eventstore.ParseInstant(value.ProposedAt)
		return Item{ID: value.AnnouncementChangeProposedID, Change: value.Change, Base: value.Scopes, ProposedBy: value.ProposedBy, ProposedAt: at, Position: event.Position}, err
	case AnnouncementChangeApproved:
		value, err := DecodeAnnouncementChangeApprovedEvent(event.Event)
		if err != nil {
			return Item{}, err
		}
		row, err := load(value.Scopes.AnnouncementChangeProposedID, false)
		if err != nil {
			return Item{}, err
		}
		at, err := eventstore.ParseInstant(value.ApprovedAt)
		row.Approval = &Decision{value.ApprovedBy, at}
		return row, err
	case AnnouncementChangeRejected:
		value, err := DecodeAnnouncementChangeRejectedEvent(event.Event)
		if err != nil {
			return Item{}, err
		}
		row, err := load(value.Scopes.AnnouncementChangeProposedID, false)
		if err != nil {
			return Item{}, err
		}
		at, err := eventstore.ParseInstant(value.RejectedAt)
		row.Rejection, row.RejectionReason = &Decision{value.RejectedBy, at}, value.Reason
		return row, err
	case AnnouncementChangeCompleted:
		value, err := DecodeAnnouncementChangeCompletedEvent(event.Event)
		if err != nil {
			return Item{}, err
		}
		row, err := load(value.Scopes.AnnouncementChangeProposedID, true)
		if err != nil {
			return Item{}, err
		}
		at, err := eventstore.ParseInstant(value.CompletedAt)
		row.CompletedAt = &at
		return row, err
	case AnnouncementChangeFailed:
		value, err := DecodeAnnouncementChangeFailedEvent(event.Event)
		if err != nil {
			return Item{}, err
		}
		row, err := load(value.Scopes.AnnouncementChangeProposedID, true)
		if err != nil {
			return Item{}, err
		}
		at, err := eventstore.ParseInstant(value.FailedAt)
		row.FailedAt = &at
		return row, err
	}
	return Item{}, fmt.Errorf("%w: %s is not a change fact", eventstore.ErrInvalidEvent, event.Event.EventType)
}
