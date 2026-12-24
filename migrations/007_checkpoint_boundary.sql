-- Positions belong to one event boundary, so a checkpoint is identified by its
-- boundary and handler name. The boundary name is configuration that SQL cannot
-- see: existing rows get '' here, and startup assigns them to the application
-- boundary. New rows must always name theirs.
ALTER TABLE projector_checkpoint ADD COLUMN boundary TEXT NOT NULL DEFAULT '';
ALTER TABLE projector_checkpoint ALTER COLUMN boundary DROP DEFAULT;
ALTER TABLE projector_checkpoint DROP CONSTRAINT projector_checkpoint_name_key;
CREATE UNIQUE INDEX projector_checkpoint_boundary_name_idx ON projector_checkpoint (boundary, name);
