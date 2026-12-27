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
| Commands read an injected clock, guarded | `internal/commandclock` |
| Shared race, fault and observation helpers for command tests | `internal/eventstoretest/readers.go` |
| Read models hold one value per column; evidence in `<owner>_event_positions`, guarded | `migrations/006_event_positions.sql`, `internal/architecture` |
| All SQL outside migrations runs through sqlc, guarded | `internal/architecture` |
| NATS subjects validated on publish and subscribe | `internal/natsbus` |
| One migrated, isolated schema per PostgreSQL test | `internal/postgres/postgrestest` |
| "Just saved" reads: the next page shows what was just saved | `internal/httpui/justsaved` |
| Streams open only while the page is visible, and end with their element, guarded | `internal/views/datastar_helpers.go`, `docs/sse-lifecycle.md` |
| UI kit for the markup pages share, guarded | `internal/views/kit.templ` |
| Generated `*_templ.go` files stay out of git | `.gitignore`, `Taskfile.yml` |
| Events have no envelope ID: identity is `<eventType>Id` in the data, guarded | `internal/eventstore/types.go`, `selector_architecture_test.go` |
| Several event boundaries: a manifest each, checkpoints keyed by boundary, guarded | `internal/eventstore/manifest.go`, `internal/eventcatalog/manifest.go` |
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

### Event identity

Orisun 0.16 removed the envelope ID. An occurrence is identified by its position,
a save by its write ID, and a fact by the `<eventType>Id` field of its data.

- Read that ID through the contract's decoder. Tests may use `eventstoretest.OwnID`.
- To find one event, query its type and own ID field, and declare an index for the
  field. Nothing matches `eventId` any more, so a guard test forbids that selector.
- Handler metadata records what a handler reacted to as type and position.

PostgreSQL stores need no data migration: older events keep a hidden ID that reads
strip. The first start replaces the read functions, and older versions cannot read
after that. Back up, stop every node, then start the new version.

### Orisun 0.17 storage

Orisun 0.17 upgrades event storage on the first start and older versions cannot
open it afterwards. Events, positions, write IDs and checkpoints are kept, so read
models need no rebuild. Stop every process, back up, then start the new version.

- Commits are announced inside the process that made them, over its own embedded
  NATS, instead of through `LISTEN/NOTIFY`. An event saved by another process, such
  as `task seed` beside a running server, arrives within about 10 seconds. Set
  `ORISUN_SUBSCRIPTION_IDLE_THRESHOLD` to shorten that.
- A transaction left open elsewhere on the server no longer delays events.
- The upgrade copies each event table and needs about twice its size in free disk
  space. Grants and triggers added to that table must be applied again, and a view
  on it must be dropped first.

### Event boundaries

A boundary is a separate event log with its own positions. One save, or one
consistency check, never spans two. The starter runs one, `Application`, because
accounts and profiles read each other's facts and the rest is small. Add another for facts that
need no shared check with those, or that must grow or be secured separately.

A manifest in `internal/eventcatalog` declares a boundary's event types, indexes
and handlers. The store refuses to save, read or subscribe to any other type
(`eventstore.ErrForeignEvent`). Startup fails when the wired handlers differ from
the declared ones.

To add a boundary:

1. Write its manifest next to `Application`. Extend the test there that compares
   the manifest with the `events.go` files.
2. In `cmd/server/main.go`, call `OpenBoundary` with it, build its handlers with
   `NewPostgresCheckpointer(db, manifest.Boundary)`, check them with
   `requireDeclaredHandlers`, and start them.
3. Give its features that `BoundaryStore`, never the runtime.

Rules across boundaries:

- Refer to the other side's entity as plain data, never in `scopes`.
- To act on another boundary's event, subscribe to its store and call your own
  command. That command must be idempotent: the two writes are not atomic.
- A read model built from two boundaries needs a `boundary` column in its
  `<owner>_event_positions` key, because positions repeat across boundaries.
- Do not move event types out of a boundary that has stored events: the old
  events stay behind. Renaming a boundary likewise starts an empty log.

Migration 007 adds the boundary to stored checkpoints, and the next start assigns
existing ones to `ORISUN_GENERAL_BOUNDARY`. Older versions cannot save checkpoints
after that, so stop every node first.

### Record and process layers

Use two layers when a change needs someone's approval. Announcements are the
example: one member proposes, another approves, and everyone reads the result.

| Layer | Package | Facts |
| --- | --- | --- |
| Record: what is true | `internal/features/announcement` | *Defined*, *Revised*, *Retired* |
| Process: how it got approved | `internal/features/announcementchange` | *Proposed*, *Approved*, *Rejected*, *Completed*, *Failed* |

The process package imports the record package, never the reverse, and process
events point down at record facts in `scopes`. Anything that needs only the
current state reads the record and ignores proposals.

1. A proposal pins the revision its author saw. Proposing or approving against a
   later revision is refused.
2. The approval changes nothing by itself. It allocates an `operationId`.
3. The execution reaction runs the record command, whose fact takes the operation
   ID as its own ID. A redelivered approval therefore finds the first outcome.
4. The completion reaction closes the change from the stored record fact. Record
   facts nobody proposed are skipped.
5. Two approved changes can still meet. The second one becomes *Failed*, naming
   the revision or retirement that got there first. Any other error is retried.

The reviewer must differ from the proposer. The starter has no roles, so any
verified member may review, and one person can register two accounts. Check a
permission in `announcement_handlers.go` before you rely on review.

Announcement text is stored as plain text in events, so keep personal data out
of it. A proposal cannot be withdrawn; another member has to reject it.

Guards in `registration_architecture_test.go` keep process symbols out of the
record package and success out of the execution reaction. To remove the example,
delete both packages, their pages, queries, migrations 008 and 009, and their lines in
the manifest, indexes, reset and `cmd/server/main.go`.

### Development reseed

`task reseed` empties the development database and fills it with the demo data
again. Use it after changing event contracts, or when `task seed` refuses because
demo data was edited. See `docs/development-seed.md` for what it deletes and
when it refuses.

- `postgres.HoldApplicationLock` keeps a reseed and a running app apart. Every
  development run shares the lock; the reseed needs it alone.
- `developmentseed.Clock` dates the new history over the past two weeks. Call
  `pause` between steps of a demo history to let its time pass. `task seed` keeps
  the wall clock, because it may add to existing facts.

### Command clock

Commands take the moment from `commandclock.Now(ctx)`, read once per decision.
Tests fix it with `commandclock.WithNow(ctx, instant)`. Sessions, rate limits,
logs and audit `capturedAt` stay on the wall clock; the guard lists those files.
PostgreSQL also filters expired reset tokens with its own `now()`, so a fixed
clock does not affect that query.

### Command test kit

| Helper | Use |
| --- | --- |
| `AfterRead(t, store, match, compete)` | A competing write lands between a command's read and its save |
| `Race(t, store, match, first, second)` | Two commands read together; exactly one may write |
| `Faults{OnRead, OnSave}` | A read or save fails |
| `Recorder`, `AssertConsistency` | The write persisted exactly the observations it read |

Pick the read with `Reading(eventType, keys...)`. `AfterRead` and `Race` fail
the test when the selected read never happens, so a race cannot silently stop
being tested after a handler changes its queries.

### Read models

One value per column: no JSON or array columns. A repeated value gets a child
table. Each read model built from events has an `<owner>_event_positions` table
keyed by `(row_key, commit_position, prepare_position)`, with a unique index on
the position for replay lookup. That index assumes one occurrence builds one
row of the read model; use a plain index if a new model fans out.

To add one: create both tables in a new migration, save the evidence row in the
same transaction as the state, add the reset query, and list the model in
`internal/architecture/read_models_test.go`.

### Just saved

A command returns once its events are stored; read models follow a moment later.
`justsaved` closes that gap, waiting up to three seconds.

- `Wait` holds a redirect after an edit. Return the stored `Position` from the
  command and wait until the read model behind the *next page* reaches it. Name,
  bio and image saves do this. Skip it when the command stored nothing.
- `Read` is for the page of one record: a record that is missing gets a moment to
  appear before the page answers 404. No page here needs it yet.

Neither is needed when the current page has a live stream, as todos do. When the
wait runs out, the redirect happens anyway, because the save has succeeded.

### UI kit

`kit.templ` owns the markup that several pages share: `PageHeader`, `FormPanel`,
`FormField`, `FormError`, `EmptyState`, `StatusBadge`, `Working`, `Dialog`,
`SseIndicator`, `FilterBar`, `FilterSelect`, `Pager`, `DetailList` and `Timeline`.
`kit_test.go` fails when a page writes that markup itself. Add a
component when a second page needs it, together with its rule in that test.
Status colors go by meaning (`ToneSuccess`, `ToneOpen`, `ToneNeutral`).

### Registers

A register is a long list with filters and pages. `/announcements/changes` is the
example. Filters and the page live in the address, so a view can be bookmarked,
and it works without JavaScript.

- `keyset.Load` pages by time and ID instead of row number. New rows never shift
  a page, and deep pages cost the same as the first.
- Write one query per direction, ordered by `(time, id)`, with `LIMIT @row_limit`.
  Add an index of `(filter, time, id)` for each selective filter.
- Put a status that is derived from several columns in a generated column, as
  migration 009 does, so it can be indexed and cannot disagree with them.
- Registers are not live: rows would move while someone reads. The page of one
  record is, and so is a short list such as the announcements board.

## To adopt

| # | Pattern | Starter today | Notes |
| --- | --- | --- | --- |
| 1 | Personal data as plain values in dedicated `Pii` events, erased by tombstoning the event | Encrypted per subject, erased by deleting the key | Blocked until Orisun ships tombstoning. The split into `Pii` events can land earlier; keep encryption until erasure works without it |

## Needs a decision

- **Event storage.** The application keeps events in SQLite and read models in
  PostgreSQL. This branch keeps both in PostgreSQL.

## Do not port back

The starter's `internal/viewstore` and stream lifecycle handling are newer:
watchers keep the latest snapshot when full and stop with their context.
