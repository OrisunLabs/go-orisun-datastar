-- name: ResetReadModelAuthSessions :exec
DELETE FROM auth_session;

-- name: ResetReadModelAuthAccounts :exec
DELETE FROM auth_account;

-- name: ResetReadModelAuthUsers :exec
DELETE FROM auth_user;

-- name: ResetReadModelAuthEventPositions :exec
-- Evidence for erased accounts stays, like their erasure marker.
DELETE FROM auth_event_positions p
WHERE NOT EXISTS (SELECT 1 FROM auth_erased_users e WHERE e.user_id = p.row_key);

-- name: ResetReadModelAuthVerifications :exec
DELETE FROM auth_verification;

-- name: ResetReadModelProfiles :exec
DELETE FROM profile_stats;

-- name: ResetReadModelTodos :exec
DELETE FROM todo_items;

-- name: ResetReadModelAnnouncements :exec
DELETE FROM announcement_items;

-- name: ResetReadModelAnnouncementChanges :exec
DELETE FROM announcement_change_items;

-- name: ResetEventHandlerCheckpoints :exec
DELETE FROM projector_checkpoint;
