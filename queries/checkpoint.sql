-- name: GetEventHandlerCheckpoint :one
SELECT commit_position, prepare_position
FROM projector_checkpoint
WHERE boundary = @boundary AND name = @name;

-- name: UpsertEventHandlerCheckpoint :exec
INSERT INTO projector_checkpoint (id, boundary, name, commit_position, prepare_position, updated_at)
VALUES (@id, @boundary, @name, @commit_position, @prepare_position, CURRENT_TIMESTAMP)
ON CONFLICT (boundary, name) DO UPDATE
SET commit_position = EXCLUDED.commit_position,
    prepare_position = EXCLUDED.prepare_position,
    updated_at = CURRENT_TIMESTAMP;

-- name: AssignCheckpointsWithoutBoundary :execrows
-- Checkpoints saved before they recorded a boundary (migration 007).
UPDATE projector_checkpoint SET boundary = @boundary WHERE boundary = '';
