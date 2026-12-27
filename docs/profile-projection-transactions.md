# Profile projection transactions

`project.go` owns typed registration/name, bio, avatar and header-image transitions. The SQLite adapter binds generated queries to an active owner transaction and rejects unbound, foreign, nested and expired contexts. `BEGIN IMMEDIATE` serializes writers before reads; the serial subscription owns source ordering between batches.

Each occurrence checks full-position replay evidence before decoding or key access, loads current state, folds its fields and saves state, watermark and evidence before the next occurrence. Later occurrences see earlier uncommitted writes. Failure rolls back the whole batch. Invalidation publishes only after commit and recovers routing from retained receipts on retry.

The schema is `migrations/001_init.sql` plus the numbered files after it, each applied once. Occurrence evidence is one row per full position in `profile_event_positions`, found through a unique position index and deleted with its profile. `006_event_positions.sql` moves it there from the former JSON column, so existing databases need no reset. Primary keys serve state loads.

Auth consumes profile events through its own owning projection. Account deletion removes the profile row and its evidence; permanent profile erasure is a separate conversion. This port preserves that policy.

Native tests run under ordinary `task test`, using isolated temporary SQLite files. They verify interleaved-user partition equivalence, own-write visibility, concurrent reader isolation, full-position replay, historical preservation, field clearing, real SQL/decryption rollback and transaction lifetime. Pure tests verify post-commit publication and retry. Application databases are never reset or seeded by verification.
