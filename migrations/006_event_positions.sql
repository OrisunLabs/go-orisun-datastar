-- Read models hold one value per column. The occurrences a row was built from
-- move from a JSON column to one child row each. Existing evidence is carried
-- over, so neither a reset nor a replay is needed.
--
-- The primary key answers "what built this row"; the unique position index
-- answers "was this occurrence applied, and to which row" during redelivery.

CREATE TABLE IF NOT EXISTS todo_event_positions
(
    row_key          TEXT   NOT NULL REFERENCES todo_items (todo_id) ON DELETE CASCADE,
    commit_position  BIGINT NOT NULL CHECK (commit_position >= 0),
    prepare_position BIGINT NOT NULL CHECK (prepare_position >= 0),
    event_type       TEXT   NOT NULL,
    PRIMARY KEY (row_key, commit_position, prepare_position)
);
CREATE UNIQUE INDEX IF NOT EXISTS todo_event_positions_occurrence_idx ON todo_event_positions (commit_position, prepare_position);

CREATE TABLE IF NOT EXISTS profile_event_positions
(
    row_key          TEXT   NOT NULL REFERENCES profile_stats (user_id) ON DELETE CASCADE,
    commit_position  BIGINT NOT NULL CHECK (commit_position >= 0),
    prepare_position BIGINT NOT NULL CHECK (prepare_position >= 0),
    event_type       TEXT   NOT NULL,
    PRIMARY KEY (row_key, commit_position, prepare_position)
);
CREATE UNIQUE INDEX IF NOT EXISTS profile_event_positions_occurrence_idx ON profile_event_positions (commit_position, prepare_position);

-- No reference to auth_user: this evidence outlives the row that account
-- erasure removes, so delayed events stay recognized. It holds no personal data.
CREATE TABLE IF NOT EXISTS auth_event_positions
(
    row_key          TEXT   NOT NULL,
    commit_position  BIGINT NOT NULL CHECK (commit_position >= 0),
    prepare_position BIGINT NOT NULL CHECK (prepare_position >= 0),
    event_type       TEXT   NOT NULL,
    PRIMARY KEY (row_key, commit_position, prepare_position)
);
CREATE UNIQUE INDEX IF NOT EXISTS auth_event_positions_occurrence_idx ON auth_event_positions (commit_position, prepare_position);

-- Evidence was keyed "<commit>/<prepare>" with the event type inside.
INSERT INTO todo_event_positions (row_key, commit_position, prepare_position, event_type)
SELECT t.todo_id, split_part(e.key, '/', 1)::bigint, split_part(e.key, '/', 2)::bigint, e.value ->> 'eventType'
FROM todo_items t
         CROSS JOIN LATERAL jsonb_each(t.event_positions) e;

INSERT INTO profile_event_positions (row_key, commit_position, prepare_position, event_type)
SELECT p.user_id, split_part(e.key, '/', 1)::bigint, split_part(e.key, '/', 2)::bigint, e.value ->> 'eventType'
FROM profile_stats p
         CROSS JOIN LATERAL jsonb_each(p.event_positions) e;

INSERT INTO auth_event_positions (row_key, commit_position, prepare_position, event_type)
SELECT o.user_id, split_part(e.key, '/', 1)::bigint, split_part(e.key, '/', 2)::bigint, e.value ->> 'eventType'
FROM (SELECT id AS user_id, event_positions FROM auth_user
      UNION ALL
      SELECT user_id, event_positions FROM auth_erased_users) o
         CROSS JOIN LATERAL jsonb_each(o.event_positions) e;

-- Dropping the columns also drops their GIN indexes.
ALTER TABLE todo_items DROP COLUMN event_positions;
ALTER TABLE profile_stats DROP COLUMN event_positions;
ALTER TABLE auth_user DROP COLUMN event_positions;
ALTER TABLE auth_erased_users DROP COLUMN event_positions;

-- Served only the replay lookup that todo_event_positions now answers.
DROP INDEX IF EXISTS todo_items_projection_position_idx;
