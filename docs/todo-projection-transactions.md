# Todo projection transactions

`contracts.go` exposes typed owner state, lifecycle facts and occurrence identity; `project.go` interprets them without generated SQL or database types. The SQLite repository owns transaction lifetime and SQL mapping.

`ProjectBatch` handles an ordered sequence in one owner transaction. Each occurrence checks full-position evidence, reads current state, folds its change, then saves state, watermark and receipt before the next event. Later reads see earlier uncommitted writes. A failure rolls back the whole batch; invalidation publishes only after commit. Replays recover routing from retained evidence without decoding old payloads.

`BEGIN IMMEDIATE` serializes all SQLite writers before reads. Context binding rejects unbound, foreign, nested and expired transactions. This provides exclusion; the serial subscriber still owns source order between batches. WAL allows readers to see the last committed state while a writer is active.

SQLite derives `completed` from the latest retained completion/reopening full positions. Native checks enforce complete lifecycle triples and reject negative/future positions. The commit/prepare watermark guards replacement state; `todo_event_positions` holds one row per occurrence with its event type and full position. State, watermark and the new evidence row are saved in the same transaction.

`todo_items` has B-tree indexes for the user and list predicates. `todo_event_positions` has a unique index on the full position for replay lookup, and its rows are deleted with their todo.

Run `task test`, `task vet`, `task build` and `git diff --check`. Native SQLite tests run automatically in private files and cover retained lifecycle facts, partition equivalence, full-position identity, replay without keys, own-write visibility, independent reader isolation, actual SQL-failure rollback and transaction lifetime. Migration `006_event_positions.sql` moves evidence from the former JSON column, so existing databases need no reset or replay.
