-- name: ListOpenAnnouncementChanges :many
SELECT * FROM announcement_change_items
WHERE rejected_at IS NULL AND completed_at IS NULL AND failed_at IS NULL
ORDER BY proposed_at, change_id
LIMIT 50;

-- name: ListClosedAnnouncementChanges :many
SELECT * FROM announcement_change_items
WHERE rejected_at IS NOT NULL OR completed_at IS NOT NULL OR failed_at IS NOT NULL
ORDER BY proposed_at DESC, change_id DESC
LIMIT 10;

-- name: GetAnnouncementChange :one
SELECT * FROM announcement_change_items WHERE change_id = @change_id;

-- name: LockAnnouncementChangeProjection :exec
SELECT pg_advisory_xact_lock(hashtextextended('announcement-change-projection', 0));

-- name: AnnouncementChangeOccurrenceProcessed :one
SELECT EXISTS (SELECT 1 FROM announcement_change_event_positions
               WHERE commit_position = @commit_position AND prepare_position = @prepare_position) AS processed;

-- name: SaveAnnouncementChange :execrows
INSERT INTO announcement_change_items(change_id, kind, announcement_id, base_revision_id, title, body, reason, proposed_by, proposed_at,
                                      approved_by, approved_at, rejected_by, rejected_at, rejection_reason, completed_at, failed_at,
                                      last_event_commit_position, last_event_prepare_position)
VALUES (@change_id, @kind, @announcement_id, @base_revision_id, @title, @body, @reason, @proposed_by, @proposed_at,
        @approved_by, @approved_at, @rejected_by, @rejected_at, @rejection_reason, @completed_at, @failed_at,
        @last_event_commit_position, @last_event_prepare_position)
ON CONFLICT (change_id) DO UPDATE SET approved_by=excluded.approved_by,
                                      approved_at=excluded.approved_at,
                                      rejected_by=excluded.rejected_by,
                                      rejected_at=excluded.rejected_at,
                                      rejection_reason=excluded.rejection_reason,
                                      completed_at=excluded.completed_at,
                                      failed_at=excluded.failed_at,
                                      last_event_commit_position=excluded.last_event_commit_position,
                                      last_event_prepare_position=excluded.last_event_prepare_position
WHERE (announcement_change_items.last_event_commit_position, announcement_change_items.last_event_prepare_position) <
      (excluded.last_event_commit_position, excluded.last_event_prepare_position);

-- name: AddAnnouncementChangeEventPosition :exec
INSERT INTO announcement_change_event_positions(row_key, commit_position, prepare_position, event_type)
VALUES (@row_key, @commit_position, @prepare_position, @event_type);

-- name: ListAnnouncementChangesOlder :many
SELECT * FROM announcement_change_items
WHERE (sqlc.narg(status)::text IS NULL OR status = sqlc.narg(status))
  AND (sqlc.narg(kind)::text IS NULL OR kind = sqlc.narg(kind))
  AND (sqlc.narg(proposed_by)::text IS NULL OR proposed_by = sqlc.narg(proposed_by))
  AND (sqlc.narg(from_at)::timestamptz IS NULL OR (proposed_at, change_id) < (sqlc.narg(from_at), sqlc.narg(from_id)::text))
ORDER BY proposed_at DESC, change_id DESC
LIMIT @row_limit;

-- name: ListAnnouncementChangesNewer :many
SELECT * FROM announcement_change_items
WHERE (sqlc.narg(status)::text IS NULL OR status = sqlc.narg(status))
  AND (sqlc.narg(kind)::text IS NULL OR kind = sqlc.narg(kind))
  AND (sqlc.narg(proposed_by)::text IS NULL OR proposed_by = sqlc.narg(proposed_by))
  AND (proposed_at, change_id) > (@from_at::timestamptz, @from_id::text)
ORDER BY proposed_at, change_id
LIMIT @row_limit;
