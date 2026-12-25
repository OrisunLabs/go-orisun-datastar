-- PostgreSQL derives the status from the facts in the row, so it cannot disagree
-- with them, and the register can filter by it through an index.
ALTER TABLE announcement_change_items
    ADD COLUMN IF NOT EXISTS status TEXT NOT NULL GENERATED ALWAYS AS (
        CASE
            WHEN rejected_at IS NOT NULL THEN 'rejected'
            WHEN failed_at IS NOT NULL THEN 'failed'
            WHEN completed_at IS NOT NULL THEN 'completed'
            WHEN approved_at IS NOT NULL THEN 'approved'
            ELSE 'waiting'
            END
        ) STORED;

CREATE INDEX IF NOT EXISTS announcement_change_items_register_idx ON announcement_change_items (proposed_at, change_id);
CREATE INDEX IF NOT EXISTS announcement_change_items_status_idx ON announcement_change_items (status, proposed_at, change_id);
CREATE INDEX IF NOT EXISTS announcement_change_items_proposer_idx ON announcement_change_items (proposed_by, proposed_at, change_id);
