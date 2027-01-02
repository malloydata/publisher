<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# publisher.db migrations

The search index's file, [`publisher.db.derived`](local-state.md#the-search-indexs-file), has none: a file of another
shape is deleted and made again.

Publisher's own database, `publisher.db`, changes shape only through recorded, forward-only migrations in
`packages/server/src/storage/migrations/`. Every boot applies the ones the store has not recorded, then checks
that the store holds the schema they declare. This is step 3's migration runner from
[publisher-v1.md](publisher-v1.md#schema-evolution); this page is how to write a migration and what each
refusal means.

## What a boot does

1. Creates the ledger, `schema_migrations`, if the store has none.
2. Refuses the store, before changing anything, if the ledger records a migration this release does not know
   whose `compatible_with_prior` is false: `PUBLISHER_STORE_TOO_NEW`. A newer release's migrations that are all
   compatible are ignored, and the store opens as it is.
3. Refuses the store, before changing anything, if the ledger records a migration this release knows under
   another name or another checksum, that is, a migration changed after this store applied it:
   `PUBLISHER_STORE_MIGRATION_CHANGED`. Every recorded migration is checked on every boot.
4. Applies, in id order, every migration this release knows and the ledger does not record. Each runs in its
   own transaction with its ledger row, so a migration that throws, or a process killed inside one, leaves
   neither behind and the next boot applies it again.
5. Builds the schema the migrations declare in an empty in-memory database and compares the store with it:
   every declared table and column, with its type, nullability, default and constraints. A difference refuses
   the store: `PUBLISHER_STORE_SCHEMA_MISMATCH`, naming each one. What the store holds beyond the declaration
   (a newer release's table or column, a relic no release reads) is left alone. A retired table (`RETIRED_TABLES`, see
   [Dropping a table](#dropping-a-table)) the store lacks is not a difference.

```mermaid
flowchart TD
    A["Open publisher.db"] --> B["Create schema_migrations if absent"]
    B --> C{"Ledger has a migration this release does not know,<br/>marked compatible_with_prior = false?"}
    C -- yes --> R1["Refuse: PUBLISHER_STORE_TOO_NEW"]
    C -- no --> D{"A recorded migration's name or file hash<br/>differs from this release's copy?"}
    D -- yes --> R2["Refuse: PUBLISHER_STORE_MIGRATION_CHANGED"]
    D -- no --> E["Apply each unrecorded migration in id order,<br/>one transaction each, ledger row in the same transaction"]
    E --> F{"Store schema equals the schema the migrations<br/>build in an empty in-memory database?"}
    F -- "no: a declared table or column missing or different" --> R3["Refuse: PUBLISHER_STORE_SCHEMA_MISMATCH"]
    F -- "yes: extras from a newer release are fine" --> G["Ready"]
```

A refusal stops startup with `PUBLISHER_INIT_FAILED`: its message names the code, says in words why the store
cannot be used, and lists the ways to recover for that reason. Readiness never turns `200`, and `publisher.db`
is not changed by the refusal. The server stays up, not ready, with `publisher.db` closed, until it is
restarted. A store DuckDB cannot read at all is refused the same way, with `PUBLISHER_STORE_UNREADABLE`.

That is the default, `store.onUnusable: refuse`. The refusal writes nothing, but a
`PUBLISHER_STORE_SCHEMA_MISMATCH` comes after this release has applied the migrations the store lacked, which
stay applied. A deployment whose store is a projection an orchestrator rebuilds (a worker pool whose control
plane places packages again) can set `store.onUnusable: recreate` (`PUBLISHER_STORE_ON_UNUSABLE`). A store too
new for this release (a rollback), or one DuckDB cannot read, is then set aside, each file on its own disk: `publisher.db` and its `.wal` under `.unusable/<time>/` in the
[store's directory](local-state.md#the-stores-directory) (the server root, unless `store.directory` is set), and
the entries of `publisher_data/` under `publisher_data/.unusable/<time>/`. The boot starts on an empty store.
The search index's file, `publisher.db.derived`, is deleted and not set aside: it can be made again, and holds values
read from databases. It
logs why the store was unusable and where it was set aside (`store_recreated`), and counts
`publisher_store_recreations_total{reason}`; `publisher_store_set_aside` is how many are there now. The move is
journalled, so a boot that stops partway is finished by the next. A changed migration or a schema mismatch are refused under either setting: they mean this release
disagrees with the store, and recreating would hide a broken release. A store another process holds or has
replaced is never set aside (`store_recreate_refused`), and the boot refuses. What was created through the API
is gone from the running server, so a standalone server keeps `refuse` ([configuration.md](configuration.md)).

| Code | Means | What to do |
|---|---|---|
| `PUBLISHER_STORE_TOO_NEW` | A newer release migrated the store in a way this one cannot read. It names the migrations. | Run that release or a newer one. Or set `store.onUnusable: recreate`, or start once with `--initialize-storage`; both discard what was created through the API. |
| `PUBLISHER_STORE_UNREADABLE` | DuckDB cannot read `publisher.db`: not a database file, cut short, or a block or log entry that fails its check. It quotes DuckDB's reason. | Restore the whole backup set, taken together at the same path: `publisher.db`, its `.wal` and `publisher_data/` ([local-state.md](local-state.md#what-a-backup-must-include)). Or set `store.onUnusable: recreate`, or move `publisher.db` and its `.wal` out of the root and start again on an empty store. `--initialize-storage` cannot help: it must open the store to rebuild it. |
| `PUBLISHER_STORE_MIGRATION_CHANGED` | A migration the store applied was edited or renamed afterwards, so its current form never ran here. It names each, with the recorded and current checksums in full. | Run the release that migrated the store, or restore a backup. The fix for the edit is a new migration and the edited one put back. If the change was deliberate and the store matches, [repair the checksum](#repairing-a-checksum). `--initialize-storage` rebuilds the store from the config and discards what was created through the API. |
| `PUBLISHER_STORE_SCHEMA_MISMATCH` | The store differs from the schema the migrations declare, and no migration explains it: changed by hand, by an unreleased build, or by an older release's `--init` that kept the ledger. | Restore a backup of `publisher.db`, or start with `--initialize-storage`, which rebuilds the store from the config and discards what was created through the API. |

## Startup with and without `--initialize-storage`

```mermaid
flowchart TD
    S["Startup"] --> I{"--initialize-storage?"}
    I -- yes --> D["Drop every table the store holds<br/>except the retrieval caches,<br/>schema_migrations included"]
    I -- no --> X{"publisher.db exists?"}
    X -- no --> C["DuckDB creates an empty file"]
    X -- yes --> L{"Has schema_migrations?"}
    D --> ALL["Boot steps above with an empty ledger:<br/>apply every migration and record it"]
    C --> ALL
    L -- "no: written by 0.18.10 or earlier" --> ALL
    L -- yes --> SOME["Boot steps above: too-new and changed checks,<br/>then only the unrecorded migrations"]
    ALL --> SHAPE["Shape check, then ready or refused"]
    SOME --> SHAPE
```

| Case | What the boot does |
|---|---|
| No `--initialize-storage`, no `publisher.db` (a fresh root) | DuckDB creates the file. The ledger is created, every migration (0001–0020) is applied and recorded, and the shape check runs |
| No `--initialize-storage`, `publisher.db` from 0.18.10 or earlier (no ledger) | Applies 0001–0019 once (no-ops for what the store already holds) and every later migration, and records them. A difference no migration explains refuses the store (`PUBLISHER_STORE_SCHEMA_MISMATCH`); earlier releases only logged it. Later boots apply nothing |
| No `--initialize-storage`, `publisher.db` with a ledger | Refuses a store migrated by an incompatible newer release (`PUBLISHER_STORE_TOO_NEW`) or one whose applied migrations changed (`PUBLISHER_STORE_MIGRATION_CHANGED`); otherwise applies only the unrecorded migrations, then the shape check |
| `--initialize-storage`, `publisher.db` exists | Drops every table the store holds except the retrieval caches, read from the store, so relics and the ledger go too, and drops a retrieval cache table whose shape differs from what the migrations declare; then applies every migration and records them. The too-new and changed checks cannot fire, because the ledger is gone: this is the recovery for both, at the cost of what was created through the API |
| `--initialize-storage`, no `publisher.db` | As a fresh root |

In every case `--initialize-storage` also deletes `publisher_data/` and reloads environments, connections,
destinations, packages and the theme from the config, keeping the retrieval rows of the packages the config
lists; a boot on empty storage loads the config.

## Rolling back a release

Nothing in the store is rolled back. Release N-1 checks the checksums of the migrations it knows, skips the ones
release N added if they all say the release before them can read the store, and refuses otherwise:

```mermaid
sequenceDiagram
    participant N as Release N, knows 0001-0020
    participant DB as publisher.db
    participant P as Release N-1, knows 0001-0019
    N->>DB: apply 0020, ledger now ends at 0020
    Note over N,P: roll back to N-1
    P->>DB: read ledger, verify checksums of 0001-0019 only
    alt 0020 is compatibleWithPrior true, adds a nullable column
        P->>DB: skip 0020, apply nothing, shape check ignores the extra column
        Note over P: ready, serves the store
    else 0020 is compatibleWithPrior false
        Note over P: refused PUBLISHER_STORE_TOO_NEW, store unchanged
    else 0020 is marked compatible but drops a column N-1 declares
        Note over P: refused PUBLISHER_STORE_SCHEMA_MISMATCH naming the column, store unchanged
    end
    N->>DB: roll forward: checksums match, applies nothing, ready
```

- After a refused rollback, roll forward to N, or restore a backup of `publisher.db` taken before the upgrade.
- The boot cannot see a migration marked compatible that changes what existing data means (a new format in an
  existing column). The `downgrade` check catches that before merge, by having the latest release serve a store
  this build wrote (see [Tests](#tests)).
- 0.32.0 can roll back only to 0.31.3 or later, with the same `store.secretsKey` set. 0046 marks 0041 as not
  compatible with the release before it, so 0.30.x and older refuse the store with `PUBLISHER_STORE_TOO_NEW`;
  0.31.0 to 0.31.2 refuse it with `PUBLISHER_STORE_SCHEMA_MISMATCH`, for `versions.host_owned`, which 0045 drops.
- `store.onUnusable: recreate` sets a store that is too new aside and starts with an empty one, so under it
  0.30.x and 0.29.x start without what was created through the API. A second such rollback first deletes the
  store set aside before. Copy `.unusable/<time>/` elsewhere before you start 0.32.0 again.

## When a boot is interrupted

Each migration commits together with its ledger row, so a process killed inside one leaves the store at the
last committed migration, and the next boot carries on from there:

```mermaid
sequenceDiagram
    participant S as Server
    participant DB as publisher.db
    S->>DB: 0001 to 0015 applied and recorded, one transaction each
    S->>DB: BEGIN 0016, ALTER TABLE versions ADD host_owned
    Note over S: SIGKILL
    Note over DB: 0016 rolled back, ledger ends at 0015, no host_owned column
    S->>DB: next boot applies 0016 to 0019 and records them
    Note over S: ready, every row unchanged
```

## The ledger

```sql
CREATE TABLE schema_migrations (
  version INTEGER PRIMARY KEY, name VARCHAR NOT NULL, checksum VARCHAR NOT NULL,
  compatible_with_prior BOOLEAN NOT NULL, applied_at TIMESTAMP NOT NULL);
```

`checksum` is the SHA-256 of the migration's file, `run` step included, followed by the text of each sibling
module it imports other than `./migration` (today `introspect.ts`), so an edit to the file, its `run` step, or a guard
it calls changes it. CRLF is read as LF. The server does not hash its files at runtime: it ships as a Bun bundle,
which rewrites a `run` step's source. It reads the committed `checksums.ts`, so the bundle carries each file's own
hash. `bun run generate-migration-checksums` adds the line of each new migration and never changes a recorded one:
for a file that changed after its checksum was recorded it leaves the checksum as it was, names the migration and
exits 1. `--rewrite <label>` replaces one, and is for a migration that has not shipped in a release.
`--accept-previous <label>` is for a shipped migration rewritten on purpose (below).
`migrations.spec.ts` fails while `checksums.ts` disagrees with the files.

`introspect.ts` is frozen. Its text is part of the checksums of 0001, 0009, 0010 and 0011, so any edit there, a new
function or a comment included, would refuse every store that applied them. A new helper goes in a new module. (It
replaced `guards.ts`, whose `sqlite_master` and `PRAGMA` reads Postgres lacks; those four migrations were rewritten
under [Rewriting a shipped migration on purpose](#rewriting-a-shipped-migration-on-purpose), their earlier checksums
accepted.)

### When a shipped migration is edited anyway

Say stores are at 0023 and a change edits 0020. CI fails, and the generator will not take the new checksum unless
0020 is named with `--rewrite`. If it is anyway, CI passes, and every store that applied the old 0020 is refused at its next boot, and every boot after, with
`PUBLISHER_STORE_MIGRATION_CHANGED` naming 0020; nothing in the store is changed. A store that has not applied
0020 yet, a fresh one included, runs the edited copy. So the edit splits the fleet in two, which is why a migration
that has shipped is never edited: revert the edit, and put the fix in migration 0024, which every store runs once.

```mermaid
flowchart LR
    E["0020 edited"] --> Q{"checksums.ts regenerated?"}
    Q -- no --> CI["CI fails: checksums.ts does not match the files"]
    Q -- "yes, and merged" --> S1["Stores that applied the old 0020:<br/>refused PUBLISHER_STORE_MIGRATION_CHANGED<br/>on every boot, store unchanged"]
    Q -- "yes, and merged" --> S2["Fresh stores, and stores before 0020:<br/>run the edited copy"]
    S1 --> FIX["Fix: revert the edit, ship 0021"]
    S2 --> FIX
```

Editing a migration that has not shipped (still on a branch, or on `main` with no release since) refuses only the
stores a build from that branch migrated: a developer's local `publisher.db`. Delete it, or start once with
`--initialize-storage`.

### Rewriting a shipped migration on purpose

Sometimes a shipped migration has to change without changing what it does to a store: its SQL made to run on another
database, say. Then the change is not a fix, so it does not belong in a new migration, and the stores that applied
the old copy must keep opening. `bun run generate-migration-checksums --accept-previous <label>` takes the file's new
checksum and records the old one in `MIGRATION_PREVIOUS_CHECKSUMS`, the migration's accepted earlier checksums. A
store that recorded one of them opens; the boot logs `store_migration_earlier_copy` at `debug`, naming the migration. A checksum
that is neither the current one nor a listed earlier one is still refused.

Every store keeps the original checksum, the first one listed. A store that recorded it keeps it, and a store that
applies the rewritten migration for the first time, a fresh one included, records the original rather than the new
file's. So the release before this one, which has never seen the new checksum, still opens every store after a
rollback, whichever copy migrated it, and no later release has to rewrite a recorded checksum.

Use it only when the rewrite is equivalent: a store migrated by either copy holds the same schema and rows, which the
shape check and the migration specs show. A change in what a migration does is still a new migration.

### Repairing a checksum

There is no repair command: a checksum is fixed by hand, in the ledger, and only when the change behind it was
deliberate and the store is known to match this release. Typical cases: a `schema_migrations` row edited by hand,
or a developer's store migrated by a copy of a migration that changed before it shipped. An edit to a migration
that has shipped is not one of them: revert it instead (above).

`PUBLISHER_STORE_MIGRATION_CHANGED` names each migration with the checksum the store recorded and the one this release
records for it, in full:

```
PUBLISHER_STORE_MIGRATION_CHANGED: publisher.db applied 0002_environments_packages_connections with checksum
hand-edited, and this release records 5a24aefea6c36e8a969874e017334ee34f963f9afdf3d93be00e004ea9ffd1fa. ...
```

1. **Back up the store**: copy `publisher.db`, and `publisher.db.wal` if there is one, next to it.
2. **Set the row to the checksum the refusal names** with the DuckDB CLI, which the Publisher image ships at
   `/usr/local/bin/duckdb` (pinned to the server's DuckDB version). The version is the migration's number:

   ```bash
   duckdb <root>/publisher.db "UPDATE schema_migrations SET checksum = '<the checksum the refusal names>' WHERE version = 2"
   ```

   For a migration rewritten on purpose (one `MIGRATION_PREVIOUS_CHECKSUMS` in
   `packages/server/src/storage/migrations/checksums.ts` lists), the refusal names its original checksum, the first
   one listed, which is what every store records: every release since the migration shipped knows the original, so
   the store still opens after a rollback, while the release before the rewrite would refuse the new one.

   If the refusal says the migration was renamed (`0005_old, which this release names 0005_new`), set `name` the
   same way. A server that refused the store stays up, not ready, and has closed `publisher.db`, so this works
   while it runs; on a server that is serving, DuckDB refuses with a lock error, so stop it first.
3. **Restart the server.** The next boot checks every checksum again, and still runs the shape check: a store
   whose tables differ is refused with `PUBLISHER_STORE_SCHEMA_MISMATCH`, which this does not repair.

Where the store lives decides how to reach it:

| Where Publisher runs | Run step 2 with | Then |
|---|---|---|
| Locally | `duckdb <root>/publisher.db "UPDATE …"` (`<root>` is `--root`, the current directory by default) | start it again |
| Docker | `docker exec <container> duckdb /publisher/publisher.db "UPDATE …"` (`/publisher` is the image's root) | `docker restart <container>` |
| Kubernetes, pod running | `kubectl exec <pod> -- duckdb /publisher/publisher.db "UPDATE …"` | delete the pod: a refused server fails readiness but not liveness, so nothing restarts it |
| Kubernetes, pod not running or cannot be exec'd | scale the workload to 0 (the volume is mounted by one pod at a time), start a pod from the same image with the volume at `/publisher`, run step 2 there, delete it | scale back up |

## The history before the ledger: 0001 to 0019

Releases up to 0.18.10 kept no ledger: each boot ran `CREATE TABLE IF NOT EXISTS`, a few shape-guarded drops
and a column reconcile. Those changes are migrations 0001 to 0019, one per schema change, in release order.
A store from before the ledger may hold any prefix of them, so each is idempotent: `CREATE TABLE IF NOT EXISTS`,
`ADD COLUMN IF NOT EXISTS` with no default, and drops guarded by the shape on disk. The first boot of such a store
applies all 19 (most are no-ops) and records them.

```mermaid
sequenceDiagram
    participant Old as Release 0.18.10
    participant DB as publisher.db
    participant New as This release
    Old->>DB: tables, no schema_migrations
    New->>DB: create schema_migrations
    New->>DB: apply 0001 to 0019, most are no-ops on this store, then the later migrations
    New->>DB: record each with its checksum
    New->>DB: shape check passes
    Note over New: ready, every row kept
    New->>DB: next boot reads the ledger, applies nothing
```

A table that was re-keyed is created at its original key and re-keyed by the later migration, so a fresh store
replays the history exactly. Each of these migrations' files opens with the release and change it records, and `MIGRATIONS` in
`src/storage/migrations/index.ts` lists them in order. `migrations.spec.ts` checks that migrations 1 to N on an empty store give exactly
the schema the release that migration completes declared, and that a store built from each of those releases' DDL, with a
row in every table, migrates to today's schema keeping every row a migration was not meant to drop.
`tests/fixtures/stores/schema_history.json` holds each release's DDL and shape; it is generated from the
release tags by `generate_schema_history.ts` there.

## Writing a migration

1. Add `NNNN_name.ts` with the next id: the last migration on your branch (the last entry of `MIGRATIONS`) plus one. No
   number is reserved for future work; if another PR merges first with the same id, renumber yours (it has not
   shipped, so that is safe). Export a `Migration`:

   ```ts
   export const versionColumns: Migration = {
      id: 21, // the last in MIGRATIONS plus one
      name: "version_columns",
      compatibleWithPrior: true,
      statements: [
         "ALTER TABLE versions ADD COLUMN seq BIGINT",
         "UPDATE versions SET seq = …",
      ],
   };
   ```

   Append it to `MIGRATIONS` in `index.ts`, and run `bun run generate-migration-checksums` (in
   `packages/server`) to add its line to `checksums.ts`. While the migration has not shipped, take a later
   edit's checksum with `--rewrite <label>`.
2. Use `statements` alone when the SQL is the same for every store. Add `run(tx, applyStatements)` only when
   a step depends on what the store holds (a guarded drop, a data move computed in code); it runs inside the
   migration's transaction and must issue every statement through `tx`. Everything a migration does is one
   transaction with its ledger row.
3. Set `compatibleWithPrior`. True only when the release before it can still open the store and read and write
   it correctly: a new table, a nullable column, an index, a backfill of a column it does not read. False for
   anything it would misread: a rename, a dropped or retyped column it reads, a constraint it would violate, a
   column it must write. The first `false` is the point of no return: from it on, rolling back means restoring a
   backup taken before the upgrade, and the release notes say so.

   The flag speaks for the release immediately before this one, because a rollback is to the previous release:
   that is the release the `downgrade` check runs, and the window `docs/publisher-v1.md` promises. The runner opens
   a store for any older release when every migration it does not know says `true`, so a rollback of two or more
   releases is not checked: the shape check still refuses a missing or retyped column, but a change in what data
   means is not seen. The contract step of an expand/contract change is the usual case.

   A backfill runs once, when its migration applies. Rows the previous release writes while rolled back are not
   backfilled when you roll forward again, so code that reads a backfilled column must accept the value an older
   release leaves there (usually NULL), or the backfill must also happen where rows are written. 0016 is the
   example: it filled `versions.host_owned` once, and an older release left NULL there afterwards, which readers of that
   time had to accept.

   Every migration runs on both catalogs, the embedded `publisher.db` and a Postgres one (`store.backend=postgres`), so its
   SQL must be portable.
4. Forward-only. A mistake is fixed by a new migration, never by editing one that has shipped: every store
   that applied it refuses to start (see [When a shipped migration is edited anyway](#when-a-shipped-migration-is-edited-anyway)).
   `introspect.ts` is frozen (see [The ledger](#the-ledger)): a new helper goes in a new module.
5. Keep it idempotent if it touches a retrieval cache table (`RETRIEVAL_CACHE_TABLES` in `schema.ts`):
   `--initialize-storage` keeps those tables whose shape matches, drops the ledger with everything else, and runs
   every migration again over them.

### Dropping a table

A table an earlier migration creates stays declared by that migration forever, and the shape check of every
release before 0.28.3 refuses a store that lacks a table it declares. So a table cannot be dropped in the same release that stops
using it, not even by a migration marked `compatibleWithPrior: true`: the release before would refuse the store
with `PUBLISHER_STORE_SCHEMA_MISMATCH`. Dropping one takes two releases:

1. Remove every reader and writer, empty the table with a migration if its rows should not linger (it then
   needs no clean-up on delete), and add it to `RETIRED_TABLES` in `src/storage/duckdb/schema_shape.ts`. The
   shape check still checks a retired table that is present, and accepts a store that lacks one.
2. In a release whose rollback floor holds step 1, drop it with a new migration (`DROP TABLE IF EXISTS`),
   `compatibleWithPrior: true`, and take it out of `RETIRED_TABLES`.

0042 (0.32.0) is step 2 for `entity_embeddings`, `entity_keyphrases` and `incremental_ledger`, which 0033
(0.28.3) emptied ([#2844](https://github.com/malloydata/publisher/issues/2844)), and for `catalog_nodes`,
`catalog_edges` and `dimension_values`, which 0035 (0.29.0) emptied
([#2850](https://github.com/malloydata/publisher/issues/2850)).

### What DuckDB will not do in place

The embedded store's engine sets three limits worth knowing before writing the SQL:

- `ALTER TABLE … ADD COLUMN` takes no constraint (`NOT NULL`, `UNIQUE`, `PRIMARY KEY`, `CHECK`, a foreign key);
  a bare `DEFAULT` is accepted and fills existing rows. A constrained column needs the table rebuilt.
- `DROP COLUMN`, `RENAME COLUMN` and `ALTER COLUMN … TYPE` are refused on a table that has an index or that a
  foreign key references ("Cannot alter entry … because there are entries that depend on it"). Most control
  tables have one, so such a change is expand/contract: create the new table, copy, switch the readers, and drop
  the old table a release later, with a guarded drop.
- A column follows the same two steps. In release N, stop reading and writing it and add it to
  `RETIRED_COLUMNS` (`src/storage/duckdb/schema_shape.ts`), so N's shape check accepts a store without it.
  In N+1, drop it with a `compatibleWithPrior: true` migration (on DuckDB, dropping and recreating any
  index on the table first) and take it out of `RETIRED_COLUMNS`. Read its entry there first: a column that a
  row's guard covers, such as `version_contracts.contract`, has to be emptied by its own step before the drop.
  N is then the oldest release N+1 can roll back to.
  A retired column is one that N no longer reads or writes. One that is `NOT NULL` with no default is the
  exception: N must write it while the store has it, and not name it once N+1 has dropped it, so N asks the store
  before each insert. Changing its default or nullability in N instead is a shape difference the release before
  refuses.
- Dropping the indexes and the columns in one transaction works for `packages` (0043) and is refused for
  `versions`: DuckDB refuses to drop a column that stands before an indexed one, here `seq`, even when the
  index was dropped earlier in the same transaction. So 0044 commits the index drop, and 0045 drops the
  columns and makes the indexes again.
  0.32.0 drops `packages.metadata`, `packages.manifest_path`, `version_contracts.contracts_malloy` and
  `versions.git_commit_sha` ([#2851](https://github.com/malloydata/publisher/issues/2851)), and
  `versions.host_owned`, which 0.31.3 stopped writing
  ([#2852](https://github.com/malloydata/publisher/issues/2852)). So a 0.32.0 store opens on 0.31.3 and later
  only ([Rolling back a release](#rolling-back-a-release)).
- 0.33.0 retires `version_contracts.contract` ([#3511](https://github.com/malloydata/publisher/issues/3511)): a
  version's contract is read from `contract_file` alone. Each start moves there what the old column still holds.
  0.32.x finds a whole contract in `contract_file`, and one that is not whole in the old column, where 0.33.0
  still writes it for a rollback, while the store has that column. The migration that drops it first
  takes the step in `src/test_helpers/empty_old_contracts.ts`, in the same transaction.
- On DuckDB 1.5.0 to 1.5.3 (duckdb/duckdb#23209) `ADD COLUMN IF NOT EXISTS … DEFAULT` on an existing
  fixed-width column overwrites every row with the default. Give an `IF NOT EXISTS` add no default; backfill
  with an `UPDATE` instead.

### Tests

- `src/storage/migrations/migrations.spec.ts`: the ledger, the refusals, the shape check, `--init`, the
  history against every release's schema, and that `checksums.ts` matches the files. A new migration usually needs a case
  here for the store it changes: seed the old shape, call `forgetMigrationLedger` from
  `src/test_helpers/pre_ledger_store.ts` if the shape predates the ledger, migrate, and read the rows back.
- `tests/integration/store_migrations/ledger_scenarios.integration.spec.ts`: one real server and one server root
  walked through what an operator meets: fresh, restart, a ledger row deleted, renamed and given another
  checksum, each repair this page gives, a newer release's row (compatible, then not), and a drifted retrieval
  cache table cleared by `--initialize-storage`. After each step it asserts the server's answer (ready, or
  refused with readiness 503, liveness 200 and the reason in `/api/v0/status`) and the ledger, and prints the
  ledger.
- `tests/integration/store_migrations/`: the stores 0.10.7, 0.17.1 and 0.18.10 wrote, as gzipped fixtures,
  upgraded by a second process and read back row by row; and a migration killed mid-transaction by `SIGKILL`.
  To add a release's store, run `bun hammer/store/build_fixtures.ts <version>` with `HAMMER_STORE_WORK_DIR`
  under `/tmp` (the store records absolute paths, and the fixture is committed).
- `hammer/scenarios/store-migrations/`: the same flows as hammer scenarios against the built server, in
  markdown: `## Stop`, `## Store` (SQL on the stopped store), `## Ledger` (asserts and prints
  `schema_migrations`), `## Move store` (the server root moved to another directory, as a volume at a new mount
  point, and the next boot on other ports) and `## Restart (refused)` (up, not ready, the reason cited). Run them
  with `bun hammer/run.ts --tags store-migrations`; the grammar is in `hammer/GRAMMAR.md`.
- `.github/workflows/store-migrations.yml`, on a pull request that changes `src/storage/` or these tests:
  `hammer/upgrade/run.ts` (the latest release builds, this build serves) and `hammer/store/downgrade.ts` (this
  build writes, the latest release must serve the store, each release below the rollback floor must refuse it, and
  this build reopens it without re-migrating), on both stores with a secrets key set. The
  downgrade check is what holds `compatibleWithPrior: true` to its word.

## `--initialize-storage`

Drops every table the store holds except the retrieval caches, the ledger and any relic included, then runs
every migration again. The table list is read from the store, so a table no release declares any more goes too.
A retrieval cache table is kept only while its shape matches what the migrations declare: one a newer release
changed is dropped too, recreated by the migrations and rebuilt from the models, so `--initialize-storage` clears
drift there as everywhere else.
How it combines with a store that exists or not: [Startup with and without `--initialize-storage`](#startup-with-and-without---initialize-storage).

## Backends

The runner works through the store's transaction interface. The Postgres catalog the rest of step 3 adds runs
the same migrations and the same ledger; Postgres DDL is transactional too. More than one process on one
Postgres catalog would need the runner to hold an advisory lock while it migrates; until that is settled
(publisher-v1.md, open question 4) the catalog has one process, as `publisher.db` has by its file lock.
