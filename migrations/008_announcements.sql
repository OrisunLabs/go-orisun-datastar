-- The record: what each announcement says now.
CREATE TABLE IF NOT EXISTS announcement_items
(
    announcement_id             TEXT PRIMARY KEY,
    title                       TEXT        NOT NULL,
    body                        TEXT        NOT NULL,
    revision_id                 TEXT,
    defined_by                  TEXT        NOT NULL,
    defined_at                  TIMESTAMPTZ NOT NULL,
    updated_at                  TIMESTAMPTZ NOT NULL,
    retired_at                  TIMESTAMPTZ,
    last_event_commit_position  BIGINT      NOT NULL,
    last_event_prepare_position BIGINT      NOT NULL
);
CREATE INDEX IF NOT EXISTS announcement_items_standing_idx ON announcement_items (updated_at DESC, announcement_id DESC) WHERE retired_at IS NULL;

CREATE TABLE IF NOT EXISTS announcement_event_positions
(
    row_key          TEXT   NOT NULL REFERENCES announcement_items (announcement_id) ON DELETE CASCADE,
    commit_position  BIGINT NOT NULL CHECK (commit_position >= 0),
    prepare_position BIGINT NOT NULL CHECK (prepare_position >= 0),
    event_type       TEXT   NOT NULL,
    PRIMARY KEY (row_key, commit_position, prepare_position)
);
CREATE UNIQUE INDEX IF NOT EXISTS announcement_event_positions_occurrence_idx ON announcement_event_positions (commit_position, prepare_position);

-- The process: each proposal and what became of it. Status is derived from
-- which facts are present, never stored.
CREATE TABLE IF NOT EXISTS announcement_change_items
(
    change_id                   TEXT PRIMARY KEY,
    kind                        TEXT        NOT NULL CHECK (kind IN ('define', 'revise', 'retire')),
    announcement_id             TEXT,
    base_revision_id            TEXT,
    title                       TEXT,
    body                        TEXT,
    reason                      TEXT,
    proposed_by                 TEXT        NOT NULL,
    proposed_at                 TIMESTAMPTZ NOT NULL,
    approved_by                 TEXT,
    approved_at                 TIMESTAMPTZ,
    rejected_by                 TEXT,
    rejected_at                 TIMESTAMPTZ,
    rejection_reason            TEXT,
    completed_at                TIMESTAMPTZ,
    failed_at                   TIMESTAMPTZ,
    last_event_commit_position  BIGINT      NOT NULL,
    last_event_prepare_position BIGINT      NOT NULL,
    CHECK ((kind = 'define') = (announcement_id IS NULL)),
    CHECK (base_revision_id IS NULL OR announcement_id IS NOT NULL),
    CHECK ((kind = 'retire') = (reason IS NOT NULL)),
    CHECK ((kind = 'retire') = (title IS NULL) AND (title IS NULL) = (body IS NULL)),
    CHECK ((approved_by IS NULL) = (approved_at IS NULL)),
    CHECK ((rejected_by IS NULL) = (rejected_at IS NULL) AND (rejected_by IS NULL) = (rejection_reason IS NULL)),
    CHECK (approved_at IS NULL OR rejected_at IS NULL),
    CHECK (completed_at IS NULL OR failed_at IS NULL),
    CHECK (approved_at IS NOT NULL OR (completed_at IS NULL AND failed_at IS NULL))
);
CREATE INDEX IF NOT EXISTS announcement_change_items_open_idx ON announcement_change_items (proposed_at, change_id) WHERE rejected_at IS NULL AND completed_at IS NULL AND failed_at IS NULL;
CREATE INDEX IF NOT EXISTS announcement_change_items_closed_idx ON announcement_change_items (proposed_at DESC, change_id DESC) WHERE rejected_at IS NOT NULL OR completed_at IS NOT NULL OR failed_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS announcement_change_event_positions
(
    row_key          TEXT   NOT NULL REFERENCES announcement_change_items (change_id) ON DELETE CASCADE,
    commit_position  BIGINT NOT NULL CHECK (commit_position >= 0),
    prepare_position BIGINT NOT NULL CHECK (prepare_position >= 0),
    event_type       TEXT   NOT NULL,
    PRIMARY KEY (row_key, commit_position, prepare_position)
);
CREATE UNIQUE INDEX IF NOT EXISTS announcement_change_event_positions_occurrence_idx ON announcement_change_event_positions (commit_position, prepare_position);
