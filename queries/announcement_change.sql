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
-- The first time condition lets the index seek to the page.
SELECT * FROM announcement_change_items
WHERE (CAST(@status AS TEXT) = '' OR status = CAST(@status AS TEXT))
  AND (CAST(@kind AS TEXT) = '' OR kind = CAST(@kind AS TEXT))
  AND (CAST(@proposed_by AS TEXT) = '' OR proposed_by = CAST(@proposed_by AS TEXT))
  AND proposed_at <= @from_at AND (proposed_at < @from_at OR change_id < @from_id)
ORDER BY proposed_at DESC, change_id DESC
LIMIT @row_limit;

-- name: ListAnnouncementChangesNewer :many
SELECT * FROM announcement_change_items
WHERE (CAST(@status AS TEXT) = '' OR status = CAST(@status AS TEXT))
  AND (CAST(@kind AS TEXT) = '' OR kind = CAST(@kind AS TEXT))
  AND (CAST(@proposed_by AS TEXT) = '' OR proposed_by = CAST(@proposed_by AS TEXT))
  AND proposed_at >= @from_at AND (proposed_at > @from_at OR change_id > @from_id)
ORDER BY proposed_at, change_id
LIMIT @row_limit;
