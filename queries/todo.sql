-- name: ListTodos :many
SELECT todo_id, title, completed, created_at, updated_at
FROM todo_items
WHERE user_id = @user_id
  AND deleted_at IS NULL
ORDER BY created_at DESC, todo_id DESC;

-- name: LockTodoProjection :exec
SELECT pg_advisory_xact_lock(708904201);

-- name: FindProcessedTodoProjection :one
SELECT t.todo_id, t.user_id
FROM todo_event_positions p
         JOIN todo_items t ON t.todo_id = p.row_key
WHERE p.commit_position = @commit_position
  AND p.prepare_position = @prepare_position;

-- name: LoadTodoProjection :one
SELECT todo_id,
       user_id,
       title,
       created_at,
       updated_at,
       deleted_at,
       completed_at,
       completed_commit_position,
       completed_prepare_position,
       reopened_at,
       reopened_commit_position,
       reopened_prepare_position,
       last_event_commit_position,
       last_event_prepare_position
FROM todo_items
WHERE todo_id = @todo_id FOR UPDATE;

-- name: SaveTodoProjection :execrows
INSERT INTO todo_items(todo_id, user_id, title, created_at, updated_at, deleted_at,
                       completed_at, completed_commit_position, completed_prepare_position,
                       reopened_at, reopened_commit_position, reopened_prepare_position,
                       last_event_commit_position, last_event_prepare_position)
VALUES (@todo_id, @user_id, @title, @created_at, @updated_at, @deleted_at,
        @completed_at, @completed_commit_position, @completed_prepare_position,
        @reopened_at, @reopened_commit_position, @reopened_prepare_position,
        @last_event_commit_position, @last_event_prepare_position)
ON CONFLICT (todo_id) DO UPDATE SET user_id=excluded.user_id,
                                    title=excluded.title,
                                    updated_at=excluded.updated_at,
                                    deleted_at=excluded.deleted_at,
                                    completed_at=excluded.completed_at,
                                    completed_commit_position=excluded.completed_commit_position,
                                    completed_prepare_position=excluded.completed_prepare_position,
                                    reopened_at=excluded.reopened_at,
                                    reopened_commit_position=excluded.reopened_commit_position,
                                    reopened_prepare_position=excluded.reopened_prepare_position,
                                    last_event_commit_position=excluded.last_event_commit_position,
                                    last_event_prepare_position=excluded.last_event_prepare_position
WHERE (todo_items.last_event_commit_position, todo_items.last_event_prepare_position) <
      (excluded.last_event_commit_position, excluded.last_event_prepare_position);

-- name: AddTodoEventPosition :exec
-- One row per applied occurrence; a repeated position is refused, never merged.
INSERT INTO todo_event_positions(row_key, commit_position, prepare_position, event_type)
VALUES (@row_key, @commit_position, @prepare_position, @event_type);

-- name: DeleteTodosByUserID :exec
DELETE
FROM todo_items
WHERE user_id = @user_id;

-- name: TodoProjectionReached :one
SELECT EXISTS (SELECT 1
               FROM todo_items
               WHERE todo_id = @id
                 AND (last_event_commit_position, last_event_prepare_position) >=
                     (@commit_position::bigint, @prepare_position::bigint)) AS reached;
