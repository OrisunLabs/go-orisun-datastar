# SQLite branch parity

This branch shares the starter's domain and HTTP contracts: batch-only todo commands, strict event/scopes contracts, bounded authoritative reads, atomic V2 consistency observations, protected PII, registration proposal/execution/completion, independent reset authorization/password change/completion, deletion execution/completion and ViewStore-backed progress streams.

Application persistence uses generated `database/sql` adapters with the pure Go `modernc.org/sqlite` driver. Embedded Orisun uses its SQLite runtime and the same narrow V2 adapter, boundary lifecycle and compiled indexes as command fixtures. No PostgreSQL connection is needed. Go, Orisun and tools follow `go.mod`.

The application pool enables foreign keys and a busy timeout on every connection, WAL for reader/writer coexistence and immediate write transactions before projection/cleanup reads. SQLite's database-wide writer lock replaces per-owner advisory locks while retaining transaction ownership/lifetime guards. It serializes writes across features; subscriptions remain responsible for source order. Evidence tables preserve occurrence receipts. Native SQL tests use private databases automatically and retain the command/projection/UI test coverage.

`001_init.sql` holds the schema of the first release; the numbered files after it change it. `schema_migration` records what ran, so every file runs once and existing databases upgrade on the next start. Numbers match the `postgres` branch: 002 to 005 exist only there, because this branch's `001` already includes them. Event files upgrade by themselves too. Older versions cannot read either afterwards, so copy the `data` folder before upgrading. Generated code comes from `task sqlc`, `task templ` and `task css`. Use the SQLite path settings documented in the README.

## Differences from the `postgres` branch

| Subject | Here |
| --- | --- |
| Projection lock | Every write transaction takes SQLite's single write lock at once, so no advisory locks |
| Connections | No limit on open ones. Transactions waiting for the write lock keep theirs, and the holder may need another to finish |
| Times | Stored as UTC text, which sorts in time order. Convert to UTC before saving a time that a query compares or sorts |
| Register filters | One index on `(time, id)`. SQLite plans before it knows the filters, so a rare filter walks more of that index |
| Derived status | A virtual generated column, because SQLite cannot add a stored one to an existing table |
| Canceled event reads | The adapter finishes a latest-by-criteria read whose caller has left. Orisun's SQLite reader would otherwise break the pooled connection |
| Tests | Native tests always run, on private files |

Verification passed: `task test`, `task vet`, `task build`, focused race tests and `git diff --check`. Native tests include rollback, replay, transaction ownership/lifetime, erasure contention and pool configuration/persistence. An isolated live app verified pending registration without credentials, OTP validation, accepted registration/login, todo completion/reopening, auth-owned profile propagation, reset execution/completion and new-password login, then account deletion, key destruction and retained erasure evidence. The test server was stopped; only temporary database files were used. Shared domain and templ implementations match the current common contracts; UI behavior was not redesigned by the storage port.
