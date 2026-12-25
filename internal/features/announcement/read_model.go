package announcement

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OrisunLabs/go-orisun-datastar/internal/dbsql"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// ReadModel reads and projects announcements in PostgreSQL.
type ReadModel struct{ pool *pgxpool.Pool }

func NewReadModel(pool *pgxpool.Pool) *ReadModel { return &ReadModel{pool: pool} }

// List returns the announcements that stand, latest change first.
func (m *ReadModel) List(ctx context.Context) ([]Announcement, error) {
	rows, err := dbsql.New(m.pool).ListStandingAnnouncements(ctx)
	if err != nil {
		return nil, err
	}
	announcements := make([]Announcement, 0, len(rows))
	for _, row := range rows {
		announcements = append(announcements, fromRow(row))
	}
	return announcements, nil
}

// Get returns ErrNotFound for an unknown announcement.
func (m *ReadModel) Get(ctx context.Context, id string) (Announcement, error) {
	row, err := dbsql.New(m.pool).GetAnnouncement(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Announcement{}, eventstore.ErrNotFound
	}
	return fromRow(row), err
}

// ByID returns the given announcements that exist, retired or not.
func (m *ReadModel) ByID(ctx context.Context, ids []string) (map[string]Announcement, error) {
	found := make(map[string]Announcement, len(ids))
	if len(ids) == 0 {
		return found, nil
	}
	rows, err := dbsql.New(m.pool).ListAnnouncementsByID(ctx, ids)
	for _, row := range rows {
		found[row.AnnouncementID] = fromRow(row)
	}
	return found, err
}

func (m *ReadModel) WithinTransaction(ctx context.Context, project func(ProjectionTransaction) error) error {
	return pgx.BeginFunc(ctx, m.pool, func(tx pgx.Tx) error {
		queries := dbsql.New(tx)
		if err := queries.LockAnnouncementProjection(ctx); err != nil {
			return err
		}
		return project(projection{queries})
	})
}

type projection struct{ queries *dbsql.Queries }

func (p projection) Processed(ctx context.Context, at eventstore.Position) (bool, error) {
	return p.queries.AnnouncementOccurrenceProcessed(ctx, dbsql.AnnouncementOccurrenceProcessedParams{CommitPosition: at.Commit, PreparePosition: at.Prepare})
}

func (p projection) Load(ctx context.Context, id string) (*Announcement, error) {
	row, err := p.queries.GetAnnouncement(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	loaded := fromRow(row)
	return &loaded, nil
}

func (p projection) Save(ctx context.Context, row Announcement, eventType string) error {
	params := dbsql.SaveAnnouncementParams{
		AnnouncementID: row.ID, Title: row.Title, Body: row.Body, DefinedBy: row.DefinedBy,
		DefinedAt: pgtype.Timestamptz{Time: row.DefinedAt, Valid: true}, UpdatedAt: pgtype.Timestamptz{Time: row.UpdatedAt, Valid: true},
		LastEventCommitPosition: row.Position.Commit, LastEventPreparePosition: row.Position.Prepare,
	}
	if row.RevisionID != "" {
		params.RevisionID = &row.RevisionID
	}
	if row.RetiredAt != nil {
		params.RetiredAt = pgtype.Timestamptz{Time: *row.RetiredAt, Valid: true}
	}
	saved, err := p.queries.SaveAnnouncement(ctx, params)
	if err != nil {
		return err
	}
	if saved != 1 {
		return eventstore.ErrConflict
	}
	return p.queries.AddAnnouncementEventPosition(ctx, dbsql.AddAnnouncementEventPositionParams{RowKey: row.ID, CommitPosition: row.Position.Commit, PreparePosition: row.Position.Prepare, EventType: eventType})
}

func fromRow(row dbsql.AnnouncementItem) Announcement {
	value := Announcement{
		ID: row.AnnouncementID, Title: row.Title, Body: row.Body, DefinedBy: row.DefinedBy, DefinedAt: row.DefinedAt.Time, UpdatedAt: row.UpdatedAt.Time,
		Position: eventstore.Position{Commit: row.LastEventCommitPosition, Prepare: row.LastEventPreparePosition},
	}
	if row.RevisionID != nil {
		value.RevisionID = *row.RevisionID
	}
	if row.RetiredAt.Valid {
		value.RetiredAt = &row.RetiredAt.Time
	}
	return value
}
