package eventstore

import (
	"context"
	"errors"

	"github.com/OrisunLabs/go-orisun-datastar/internal/dbsql"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresCheckpointer struct {
	queries  *dbsql.Queries
	boundary string
}

// NewPostgresCheckpointer returns the checkpoints of one boundary. Positions of
// different boundaries are not comparable, so they never share a row.
func NewPostgresCheckpointer(db *pgxpool.Pool, boundary string) *PostgresCheckpointer {
	return &PostgresCheckpointer{queries: dbsql.New(db), boundary: boundary}
}

func (c *PostgresCheckpointer) Boundary() string { return c.boundary }

func (c *PostgresCheckpointer) GetCheckpoint(ctx context.Context, name string) (Position, bool, error) {
	row, err := c.queries.GetEventHandlerCheckpoint(ctx, dbsql.GetEventHandlerCheckpointParams{Boundary: c.boundary, Name: name})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return NoEventPosition, false, nil
		}
		return NoEventPosition, false, err
	}
	return Position{Commit: row.CommitPosition, Prepare: row.PreparePosition}, true, nil
}

func (c *PostgresCheckpointer) UpdateCheckpoint(ctx context.Context, name string, position Position) error {
	return c.queries.UpsertEventHandlerCheckpoint(ctx, dbsql.UpsertEventHandlerCheckpointParams{
		ID:              uuidv7.NewString(),
		Boundary:        c.boundary,
		Name:            name,
		CommitPosition:  position.Commit,
		PreparePosition: position.Prepare,
	})
}
