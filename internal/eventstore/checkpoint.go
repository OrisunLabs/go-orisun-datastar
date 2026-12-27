package eventstore

import (
	"context"
	"database/sql"
	"errors"

	"github.com/OrisunLabs/go-orisun-datastar/internal/dbsql"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

type SQLiteCheckpointer struct {
	queries  *dbsql.Queries
	boundary string
}

// NewSQLiteCheckpointer returns the checkpoints of one boundary. Positions of
// different boundaries are not comparable, so they never share a row.
func NewSQLiteCheckpointer(db *sql.DB, boundary string) *SQLiteCheckpointer {
	return &SQLiteCheckpointer{queries: dbsql.New(db), boundary: boundary}
}

func (c *SQLiteCheckpointer) Boundary() string { return c.boundary }

func (c *SQLiteCheckpointer) GetCheckpoint(ctx context.Context, name string) (Position, bool, error) {
	row, err := c.queries.GetEventHandlerCheckpoint(ctx, dbsql.GetEventHandlerCheckpointParams{Boundary: c.boundary, Name: name})
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return NoEventPosition, false, nil
		}
		return NoEventPosition, false, err
	}
	return Position{Commit: row.CommitPosition, Prepare: row.PreparePosition}, true, nil
}

func (c *SQLiteCheckpointer) UpdateCheckpoint(ctx context.Context, name string, position Position) error {
	return c.queries.UpsertEventHandlerCheckpoint(ctx, dbsql.UpsertEventHandlerCheckpointParams{
		ID:              uuidv7.NewString(),
		Boundary:        c.boundary,
		Name:            name,
		CommitPosition:  position.Commit,
		PreparePosition: position.Prepare,
	})
}
