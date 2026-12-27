-- Positions belong to one event boundary, so a checkpoint is identified by its
-- boundary and handler name. The boundary name is configuration that SQL cannot
-- see: existing rows get '' here, and startup assigns them to the application
-- boundary. SQLite cannot drop the old unique constraint, so the table is rebuilt.
CREATE TABLE projector_checkpoint_by_boundary
(
    id               TEXT PRIMARY KEY,
    boundary         TEXT      NOT NULL,
    name             TEXT      NOT NULL,
    commit_position  BIGINT    NOT NULL,
    prepare_position BIGINT    NOT NULL,
    updated_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
INSERT INTO projector_checkpoint_by_boundary (id, boundary, name, commit_position, prepare_position, updated_at)
SELECT id, '', name, commit_position, prepare_position, updated_at
FROM projector_checkpoint;
DROP TABLE projector_checkpoint;
ALTER TABLE projector_checkpoint_by_boundary RENAME TO projector_checkpoint;
CREATE UNIQUE INDEX projector_checkpoint_boundary_name_idx ON projector_checkpoint (boundary, name);
