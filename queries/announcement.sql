-- name: ListStandingAnnouncements :many
SELECT * FROM announcement_items
WHERE retired_at IS NULL
ORDER BY updated_at DESC, announcement_id DESC
LIMIT 50;

-- name: GetAnnouncement :one
SELECT * FROM announcement_items WHERE announcement_id = @announcement_id;

-- name: LockAnnouncementProjection :exec
SELECT pg_advisory_xact_lock(hashtextextended('announcement-projection', 0));

-- name: AnnouncementOccurrenceProcessed :one
SELECT EXISTS (SELECT 1 FROM announcement_event_positions
               WHERE commit_position = @commit_position AND prepare_position = @prepare_position) AS processed;

-- name: SaveAnnouncement :execrows
INSERT INTO announcement_items(announcement_id, title, body, revision_id, defined_by, defined_at, updated_at, retired_at,
                               last_event_commit_position, last_event_prepare_position)
VALUES (@announcement_id, @title, @body, @revision_id, @defined_by, @defined_at, @updated_at, @retired_at,
        @last_event_commit_position, @last_event_prepare_position)
ON CONFLICT (announcement_id) DO UPDATE SET title=excluded.title,
                                            body=excluded.body,
                                            revision_id=excluded.revision_id,
                                            updated_at=excluded.updated_at,
                                            retired_at=excluded.retired_at,
                                            last_event_commit_position=excluded.last_event_commit_position,
                                            last_event_prepare_position=excluded.last_event_prepare_position
WHERE (announcement_items.last_event_commit_position, announcement_items.last_event_prepare_position) <
      (excluded.last_event_commit_position, excluded.last_event_prepare_position);

-- name: AddAnnouncementEventPosition :exec
INSERT INTO announcement_event_positions(row_key, commit_position, prepare_position, event_type)
VALUES (@row_key, @commit_position, @prepare_position, @event_type);

-- name: ListAnnouncementsByID :many
SELECT * FROM announcement_items WHERE announcement_id = ANY (@ids::text[]);
