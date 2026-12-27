-- SQLite derives the status from the facts in the row, so it cannot disagree
-- with them. One index serves the register: SQLite plans a query before it knows
-- the filters, so it walks that index in page order and skips other rows.
ALTER TABLE announcement_change_items
    ADD COLUMN status TEXT NOT NULL GENERATED ALWAYS AS (
        CASE
            WHEN rejected_at IS NOT NULL THEN 'rejected'
            WHEN failed_at IS NOT NULL THEN 'failed'
            WHEN completed_at IS NOT NULL THEN 'completed'
            WHEN approved_at IS NOT NULL THEN 'approved'
            ELSE 'waiting'
            END
        ) VIRTUAL;

CREATE INDEX IF NOT EXISTS announcement_change_items_register_idx ON announcement_change_items (proposed_at, change_id);
