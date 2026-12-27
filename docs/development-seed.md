# Development seed

Run `task seed` before `task dev`. Seeding is opt-in and exits without starting HTTP; normal startup never seeds. `NODE_ENV=production` rejects seeding before database access. Maintenance flags cannot be combined. Use a local development database with no concurrent application writers.

## Start over

`task reseed` asks for confirmation, then deletes the application database (`SQLITE_PATH`) and every event file in `ORISUN_SQLITE_DIR`: accounts, sessions, encryption keys, read models and all events. It then migrates and seeds. Uploaded images in `UPLOAD_DIR` stay. There is no undo.

It refuses before deleting anything when:

- `NODE_ENV=production`
- the app is running on the same files; stop `task dev` first
- the database is not a SQLite file, has tables but no `schema_migration` ledger, or its ledger lists a migration that this checkout lacks
- `ORISUN_SQLITE_DIR` holds anything other than Orisun's databases

The `.lock` files next to the database and the event folder keep a reseed and a running app apart. They are empty and may stay.

A reseeded history starts two weeks ago and spreads over several days. `task seed` dates everything now.

## Dataset

Dataset version 1 provides two verified accounts:

| Username | Email | Password |
| --- | --- | --- |
| alex.demo | alex@example.test | StarterDemo123! |
| sam.demo | sam@example.test | StarterDemo123! |

Each account owns a profile bio and four todos: active, completed, renamed then completed/reopened, and completed/deleted. Three are visible; the fourth demonstrates retained deletion history and stays out of the list. Users have separate ownership and inventories. These are public demo credentials, not production accounts.

`internal/developmentseed` composes public commands only. Signup runs registration start, OTP generation/validation, independent registration acceptance and workflow completion. Profile changes use the public bio command. Todo setup uses only the batch Create/Rename/Complete/Reopen/Delete commands, including one-item batches. There are no direct event appends or projection-row inserts. Subject-key creation remains the auth command's infrastructure dependency.

Every seed effect carries system audit metadata plus dataset/version/key/step ownership. User IDs come from recorded registration facts; the dataset reserves fixed canonical UUIDv7 todo creation IDs. Operation IDs are allocated through the normal UUIDv7 helper and recovered from recorded stages. Bounded event queries reconstruct the existing prefix before continuing. Partial failures can resume; a successful rerun appends nothing and returns the same identity/position inventory. No extra seed registry/table is needed.

A matching email/title alone does not grant ownership. The seeder rejects foreign username/email or reserved-ID collisions, changed credentials/names/profiles/todo history, deleted users and missing subject keys. It never resets credentials, restores erased data, renames another record, renews an expired completed workflow, or resets a database. Fix ownership conflicts deliberately, or start over with `task reseed`.

Seed-only startup composes the complete history before starting the projection subscribers. Other workflow/email/deletion subscribers stay off. This avoids reactions racing composition or executing unrelated pending work. Normal application startup still enables every handler. Readiness checks each owner's existing full commit/prepare watermark, including the deleted todo, plus the verified credential row. Primary-key probes serve these queries; no extra watermark columns or indexes are necessary. The command exits successfully only when the final facts are projected, with a bounded readiness timeout.

Both database branches use the same dataset, commands and readiness contract. Tests use real isolated Orisun SQLite for command histories and race barriers; native projection checks verify readiness and demo login on the owning database. Verification never targets a user's database.
