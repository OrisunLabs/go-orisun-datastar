-- name: GetEventHandlerCheckpoint :one
SELECT commit_position::bigint, prepare_position::bigint
FROM projector_checkpoint
WHERE boundary = @boundary AND name = @name;

-- name: UpsertEventHandlerCheckpoint :exec
INSERT INTO projector_checkpoint (id, boundary, name, commit_position, prepare_position, updated_at)
VALUES (@id, @boundary, @name, @commit_position, @prepare_position, now())
ON CONFLICT (boundary, name) DO UPDATE
SET commit_position = EXCLUDED.commit_position,
    prepare_position = EXCLUDED.prepare_position,
    updated_at = now();

-- name: AssignCheckpointsWithoutBoundary :execrows
-- Checkpoints saved before they recorded a boundary (migration 007).
UPDATE projector_checkpoint SET boundary = @boundary WHERE boundary = '';
