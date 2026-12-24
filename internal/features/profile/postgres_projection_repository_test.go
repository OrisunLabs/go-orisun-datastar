package profile

import (
	"context"
	"errors"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres/postgrestest"
	"testing"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstoretest"
	"github.com/OrisunLabs/go-orisun-datastar/internal/protectedpii"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
	"github.com/jackc/pgx/v5/pgxpool"
)

func nativeProfileProjection(t *testing.T) (*PostgreSQLProjectionRepository, *pgxpool.Pool) {
	t.Helper()
	pool := postgrestest.New(t)
	return NewPostgreSQLProjectionRepository(pool), pool
}

func profileSnapshot(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var snapshot string
	if err := pool.QueryRow(t.Context(), `SELECT coalesce(jsonb_agg(to_jsonb(p)-'created_at'-'updated_at'||jsonb_build_object('evidence',(SELECT jsonb_agg(to_jsonb(e) ORDER BY commit_position,prepare_position) FROM profile_event_positions e WHERE row_key=user_id)) ORDER BY user_id),'[]'::jsonb)::text FROM profile_stats p`).Scan(&snapshot); err != nil {
		t.Fatal(err)
	}
	return snapshot
}
func TestPostgresProfilePartitionsAndReplay(t *testing.T) {
	events, keys := profileProjectionHistory(t)
	baseline := ""
	for _, parts := range [][]int{{8}, {1, 1, 1, 1, 1, 1, 1, 1}, {2, 3, 3}} {
		repo, pool := nativeProfileProjection(t)
		offset := 0
		for _, size := range parts {
			if _, err := ProjectBatch(t.Context(), events[offset:offset+size], repo, keys); err != nil {
				t.Fatal(err)
			}
			offset += size
		}
		snapshot := profileSnapshot(t, pool)
		if baseline == "" {
			baseline = snapshot
		} else if baseline != snapshot {
			t.Fatal("partition-dependent rows/evidence")
		}
		replay := append([]eventstore.ResolvedEvent(nil), events...)
		for i := range replay {
			replay[i].Event.Data = nil
		}
		ids, err := ProjectBatch(t.Context(), replay, repo, nil)
		if err != nil || len(ids) != 2 {
			t.Fatalf("replay routing: %v %v", ids, err)
		}
		if snapshot != profileSnapshot(t, pool) {
			t.Fatal("replay changed state")
		}
		// An older previously unseen occurrence records evidence without reverting fields.
		historical := events[2]
		historical.Position = eventstore.Position{Commit: 41, Prepare: 99}
		if _, err := ProjectBatch(t.Context(), []eventstore.ResolvedEvent{historical}, repo, keys); err != nil {
			t.Fatal(err)
		}
		var bio string
		if err := pool.QueryRow(t.Context(), "SELECT bio FROM profile_stats WHERE user_id=$1", eventstoretest.OwnID(events[0].Event)).Scan(&bio); err != nil || bio != "" {
			t.Fatalf("historical bio reverted cleared value: %q %v", bio, err)
		}
	}
}
func TestPostgresProfileSQLAndDecryptFailuresRollBack(t *testing.T) {
	events, keys := profileProjectionHistory(t)
	repo, pool := nativeProfileProjection(t)
	if _, err := pool.Exec(t.Context(), "ALTER TABLE profile_stats ADD CONSTRAINT reject_bio CHECK(bio IS NULL)"); err != nil {
		t.Fatal(err)
	}
	if ids, err := ProjectBatch(t.Context(), events, repo, keys); err == nil || len(ids) != 0 {
		t.Fatal("SQL failure lost")
	}
	if snapshot := profileSnapshot(t, pool); snapshot != "[]" {
		t.Fatal("partial registration/evidence survived")
	}
	if _, err := pool.Exec(t.Context(), "ALTER TABLE profile_stats DROP CONSTRAINT reject_bio"); err != nil {
		t.Fatal(err)
	}
	wrong, err := protectedpii.GenerateSubjectDataKey()
	if err != nil {
		t.Fatal(err)
	}
	bad, badErr := mustProfileBio(eventstoretest.OwnID(events[0].Event), wrong)
	events[2].Event = projectionEvent(t, bad, badErr)
	if _, err := ProjectBatch(t.Context(), events, repo, keys); err == nil {
		t.Fatal("wrong-key encryption accepted")
	}
	if snapshot := profileSnapshot(t, pool); snapshot != "[]" {
		t.Fatal("decrypt failure retained prefix")
	}
}
func mustProfileBio(user string, key protectedpii.SubjectDataKey) (eventstore.DomainEvent, error) {
	return NewProfileBioUpdatedEvent(uuidv7.NewString(), "Bad key", testProfileTime(), user, key, nil)
}
func TestPostgresProfileBindingAndOwnWrites(t *testing.T) {
	repo, pool := nativeProfileProjection(t)
	if _, err := repo.LoadProfile(t.Context(), "missing"); err == nil {
		t.Fatal("unbound access")
	}
	other := NewPostgreSQLProjectionRepository(pool)
	events, keys := profileProjectionHistory(t)
	var escaped context.Context
	marker := errors.New("rollback")
	for _, rollback := range []bool{true, false} {
		err := repo.WithinTransaction(t.Context(), func(ctx context.Context) error {
			escaped = ctx
			if _, err := other.LoadProfile(ctx, "missing"); err == nil {
				t.Fatal("foreign access")
			}
			if err := repo.WithinTransaction(ctx, func(context.Context) error { return nil }); err == nil {
				t.Fatal("nested access")
			}
			change, err := decodeProfileChange(ctx, events[0], keys)
			if err != nil {
				return err
			}
			next, err := applyProfile(nil, change)
			if err != nil {
				return err
			}
			if err := repo.SaveProfile(ctx, next, change.identity()); err != nil {
				return err
			}
			own, err := repo.LoadProfile(ctx, next.UserID)
			if err != nil || own == nil {
				return errors.New("own write not observable")
			}
			owner, err := repo.FindProcessedProfile(ctx, events[0].Position)
			if err != nil || owner != next.UserID {
				return errors.New("own evidence not observable")
			}
			var count int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM profile_stats").Scan(&count); err != nil {
				return err
			}
			if count != 0 {
				t.Fatal("uncommitted state visible outside transaction")
			}
			if rollback {
				return marker
			}
			return nil
		})
		if rollback && !errors.Is(err, marker) {
			t.Fatal(err)
		}
		if !rollback && err != nil {
			t.Fatal(err)
		}
		if _, err := repo.LoadProfile(escaped, "missing"); err == nil {
			t.Fatal("escaped access")
		}
	}
}
