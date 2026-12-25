package announcementchange

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OrisunLabs/go-orisun-datastar/internal/dbsql"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// ReadModel reads and projects proposals in PostgreSQL.
type ReadModel struct{ pool *pgxpool.Pool }

func NewReadModel(pool *pgxpool.Pool) *ReadModel { return &ReadModel{pool: pool} }

// Open returns undecided proposals and approved ones still being carried out,
// oldest first.
func (m *ReadModel) Open(ctx context.Context) ([]Item, error) {
	rows, err := dbsql.New(m.pool).ListOpenAnnouncementChanges(ctx)
	return fromRows(rows), err
}

// Closed returns the latest proposals that reached an outcome.
func (m *ReadModel) Closed(ctx context.Context) ([]Item, error) {
	rows, err := dbsql.New(m.pool).ListClosedAnnouncementChanges(ctx)
	return fromRows(rows), err
}

// Get returns ErrNotFound for an unknown proposal.
func (m *ReadModel) Get(ctx context.Context, id string) (Item, error) {
	row, err := dbsql.New(m.pool).GetAnnouncementChange(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Item{}, eventstore.ErrNotFound
	}
	return fromRow(row), err
}

func (m *ReadModel) WithinTransaction(ctx context.Context, project func(ProjectionTransaction) error) error {
	return pgx.BeginFunc(ctx, m.pool, func(tx pgx.Tx) error {
		queries := dbsql.New(tx)
		if err := queries.LockAnnouncementChangeProjection(ctx); err != nil {
			return err
		}
		return project(projection{queries})
	})
}

type projection struct{ queries *dbsql.Queries }

func (p projection) Processed(ctx context.Context, at eventstore.Position) (bool, error) {
	return p.queries.AnnouncementChangeOccurrenceProcessed(ctx, dbsql.AnnouncementChangeOccurrenceProcessedParams{CommitPosition: at.Commit, PreparePosition: at.Prepare})
}

func (p projection) Load(ctx context.Context, id string) (*Item, error) {
	row, err := p.queries.GetAnnouncementChange(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	loaded := fromRow(row)
	return &loaded, nil
}

func (p projection) Save(ctx context.Context, row Item, eventType string) error {
	params := dbsql.SaveAnnouncementChangeParams{
		ChangeID: row.ID, Kind: string(row.Change.Kind), Title: optional(row.Change.Title), Body: optional(row.Change.Body), Reason: optional(row.Change.Reason),
		ProposedBy: row.ProposedBy, ProposedAt: timestamp(&row.ProposedAt), RejectionReason: optional(row.RejectionReason),
		CompletedAt: timestamp(row.CompletedAt), FailedAt: timestamp(row.FailedAt),
		LastEventCommitPosition: row.Position.Commit, LastEventPreparePosition: row.Position.Prepare,
	}
	if row.Base != nil {
		params.AnnouncementID, params.BaseRevisionID = &row.Base.AnnouncementDefinedID, optional(row.Base.AnnouncementRevisedID)
	}
	if row.Approval != nil {
		params.ApprovedBy, params.ApprovedAt = &row.Approval.By, timestamp(&row.Approval.At)
	}
	if row.Rejection != nil {
		params.RejectedBy, params.RejectedAt = &row.Rejection.By, timestamp(&row.Rejection.At)
	}
	saved, err := p.queries.SaveAnnouncementChange(ctx, params)
	if err != nil {
		return err
	}
	if saved != 1 {
		return eventstore.ErrConflict
	}
	return p.queries.AddAnnouncementChangeEventPosition(ctx, dbsql.AddAnnouncementChangeEventPositionParams{RowKey: row.ID, CommitPosition: row.Position.Commit, PreparePosition: row.Position.Prepare, EventType: eventType})
}

func fromRows(rows []dbsql.AnnouncementChangeItem) []Item {
	items := make([]Item, 0, len(rows))
	for _, row := range rows {
		items = append(items, fromRow(row))
	}
	return items
}

func fromRow(row dbsql.AnnouncementChangeItem) Item {
	item := Item{
		ID: row.ChangeID, Change: Change{Kind: Kind(row.Kind), Title: text(row.Title), Body: text(row.Body), Reason: text(row.Reason)},
		ProposedBy: row.ProposedBy, ProposedAt: row.ProposedAt.Time, RejectionReason: text(row.RejectionReason),
		Position: eventstore.Position{Commit: row.LastEventCommitPosition, Prepare: row.LastEventPreparePosition},
	}
	if row.AnnouncementID != nil {
		item.Base = &Base{*row.AnnouncementID, text(row.BaseRevisionID)}
	}
	if row.ApprovedBy != nil {
		item.Approval = &Decision{*row.ApprovedBy, row.ApprovedAt.Time}
	}
	if row.RejectedBy != nil {
		item.Rejection = &Decision{*row.RejectedBy, row.RejectedAt.Time}
	}
	if row.CompletedAt.Valid {
		item.CompletedAt = &row.CompletedAt.Time
	}
	if row.FailedAt.Valid {
		item.FailedAt = &row.FailedAt.Time
	}
	return item
}

func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func text(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func timestamp(at *time.Time) pgtype.Timestamptz {
	if at == nil {
		return pgtype.Timestamptz{}
	}
	return pgtype.Timestamptz{Time: *at, Valid: true}
}
