# Pattern backlog

Patterns proven in a larger application built from this starter, and where the
starter stands on each. Move a pattern to **Adopted** in the change that lands
it. Port the pattern, not the application's domain (ledger, parties, banking).

## Adopted

| Pattern | Where |
| --- | --- |
| One terminal V2 save per command, exact observations, slice-owned context loaders | `internal/eventstore/command_*_architecture_test.go` |
| Workflow execution and completion are separate reactions | `registration_architecture_test.go` |
| Strict event contracts, one `events.go` per package | each feature |
| Storage-independent projection fold inside one transaction | `project.go` in todo, profile, auth |
| Batched event handling with backpressure | `internal/eventstore/event_handler.go` |
| Scope validation in the event-store adapter, on write and read | `internal/eventstore/orisun_embedded.go` |
| Migration ledger: each file runs once, atomically, under a lock | `internal/postgres/postgres.go` |
| One allocator for new UUIDs, guarded | `internal/uuidv7` |
| Pool size from `POSTGRES_MAX_CONNS` | `internal/postgres/postgres.go` |

### Batched event handling

A handler receives a nonempty batch in increasing position order: up to 100
events, or whatever arrived within 25 ms of the first. The checkpoint moves only
after the whole batch succeeds, and a failed batch is retried in full.

- Projections take the batch directly and commit it in one transaction.
- Reactions wrap a per-occurrence function with `eventstore.HandleEach`. They
  must be idempotent per occurrence, because a retry revisits handled ones.
- Return `eventstore.ErrAwaitingDependency` when another projection is behind:
  the batch is retried, but logged as a wait instead of an error.

### Migration ledger

`schema_migration` records applied files. A database created before the ledger
re-runs the existing idempotent files once and is then recorded. After that,
editing an applied file does nothing on that database: add a new file instead.

## To adopt

Ordered so that each step makes the next one smaller.

| # | Pattern | Starter today | Notes |
| --- | --- | --- | --- |
| 1 | Injected command clock (`commandclock`), guarded against `time.Now` | Commands call `time.Now()` | Makes expiry and time rules testable |
| 2 | Test kit: race reader, fault injection, observation assertions | Hand-written barriers per test | Extends `internal/eventstoretest` |
| 3 | Read models in first normal form: no JSON or array columns, no GIN; provenance in `<owner>_event_positions` | `event_positions JSONB` on todo, profile and auth, with GIN on auth | Schema change plus projection replay |
| 4 | Projection guards: sqlc-only repositories, provenance table required, valid NATS subjects | None | Land with 3 |
| 5 | "Just saved" reads: a page waits briefly for its projection instead of answering 404 | None | Small helper over the subscriber |
| 6 | Streams open only while the page is visible, and end when their element is replaced | Streams open on load | Browsers allow six HTTP/1.1 connections per host |
| 7 | UI component kit: page header, register, filters, keyset pagination, dialogs, forms, detail and timeline, status badges | One `components.templ` | Add guards so pages compose the kit |
| 8 | Orisun 0.16: events have no envelope ID; identity is `<eventType>Id` in the data | Orisun 0.14 with `EventID` | Breaking for contracts and stored events |
| 9 | Several event boundaries: `BoundaryStore`, per-boundary manifest of events, indexes and handlers, checkpoints keyed by boundary | One boundary | Needs 8 settled first |
| 10 | Record and process layers: *Defined / Revised / Retired* facts separate from proposal and decision facts, with an independent checker | No example | Needs a small example feature |
| 11 | Development seed: `reseed` task, seed clock | `task seed` only | `reseed` deletes data, so development only |
| 12 | Generated `*_templ.go` files left out of git | Committed | Every task must then generate first |
| 13 | Personal data as plain values in dedicated `Pii` events, erased by tombstoning the event | Encrypted per subject, erased by deleting the key | Blocked until Orisun ships tombstoning. The split into `Pii` events can land earlier; keep encryption until erasure works without it |

## Needs a decision

- **Event storage.** The application keeps events in SQLite and read models in
  PostgreSQL. This branch keeps both in PostgreSQL.

## Do not port back

The starter's `internal/viewstore` and stream lifecycle handling are newer:
watchers keep the latest snapshot when full and stop with their context.
