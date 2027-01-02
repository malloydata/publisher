<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Local state: what a server keeps on disk, and what a restart does with it

A Publisher server keeps everything under its **root** (`--root`, `PUBLISHER_ROOT`, default the
working directory). This page lists every file and directory it writes there, which part of the
server owns it, whether it is safe to delete, what a restart does with it, and what a backup must
include. Each recovery rule in the last column is asserted by the crash matrix
(`packages/server/tests/integration/crash_matrix.integration.spec.ts`), which kills a real server
with `SIGKILL` at each persistence boundary of a publish, a delete and a run, restarts it on the same
root, and checks the result.

Safe to delete means: with the server **stopped**, deleting it loses nothing the server cannot
rebuild by itself. A server that is running holds `publisher.db` open and writes the folders below as
it serves, so nothing here is deleted under a running server.

## The layout

```
<root>/
  publisher.config.json                 yours, not the server's
  publisher.db                          the catalog store (DuckDB)
  publisher.db.wal                      its write-ahead log
  publisher.db.derived                  the search index's store (DuckDB), and its .wal
  publisher_data/
    <environment>/
      <package>/<version folder>/       one published version's files
      <connection>.duckdb               a file-backed DuckDB connection's database
      .staging/<package>-<uuid>/        a package download in progress
      .temp_<hash>/, .temp_<hash>.zip   a configured location's boot-time download
      .retired/<package>-<uuid>/        a tree set aside while it is replaced or deleted
      .restoring/<uuid>/                a previous tree an install has not committed past
      .legacy/<package>-<uuid>/         an unversioned tree held during a first versioned publish
      .install-records/<package>.json   where a package was installed from
      .storage-destinations/<name>.duckdb   a DuckLake destination's local DuckDB file
    .unusable/<time>/                   what a set-aside moved out of publisher_data/ (store.onUnusable=recreate)
    .store/                             the store's directory, when store.directory names it (see below)
    logs/                               the built-in logs environment, when logs are on (see below)
      .publisher-builtin                marks the directory as the built-in environment's
      logs.duckdb                       the logs store
      logs/                             the bundled logs package, copied at each boot
```

## What each one is

| Path                                                                                 | Owner                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Authority                                                                                                                                                                                                                                                                                                                                                                                                              | Safe to delete                                                                                                                                                                                                                                                             | On restart                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | In a backup                                                                                                                                              |
| ------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `publisher.db` and `publisher.db.wal`                                                | The storage layer (`storage/`). The API is its only writer.                                                                                                                                                                                                                                                                                                                                                                                                  | **Durable truth**: environments, connections, secrets, packages, versions and `latest`, materialization runs, manifest entries and bindings, the theme. A version's row is what makes its folder real.                                                                                                                                                                                                                 | No. Deleting it forgets every package and version; a boot from the config then publishes the configured packages again as new versions.                                                                                                                                    | Opened, and its log replayed. Runs a previous process left `PENDING` or `MANIFEST_ROWS_READY` (whoever held their lease, since only one process opens the store) are marked `FAILED` ("Interrupted: the server restarted during this run", with `metadata.errorCode` `RUN_INTERRUPTED` and `metadata.errorRetryable` `true`) before anything reads the store, so each frees its build slot. The tables such a run wrote are dropped the next time its package's build plan is derived (its load, or a run of it), unless something still names or serves them. Rows are never rebuilt from the folders. | **Yes, with its `.wal`, taken together** (stop the server, or copy both files at one moment). A copy of the database file alone loses what the log held. |
| `publisher.db.derived` and its `.wal`                                                | The storage layer (`storage/derived_store.ts`).                                                                                                                                                                                                                                                                                                                                                                                                              | Derived: the search index's vectors, the values read for `#(index)` dimensions, and source summaries.                                                                                                                                                                                                                                                                                                                  | Yes, with the server stopped. The next start makes it again, and pays for the embeddings, the summaries and the reads once more.                                                                                                                                           | Opened, or made again when it does not open, has another shape, or was found damaged ([more](#the-search-indexs-file)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | Not needed. It holds values read from databases.                                                                                                         |
| `publisher.config.json`                                                              | You.                                                                                                                                                                                                                                                                                                                                                                                                                                                         | Your declared configuration.                                                                                                                                                                                                                                                                                                                                                                                           | No.                                                                                                                                                                                                                                                                        | Read at boot; on a boot with an existing database the persisted copy wins for what the API changed (see [configuration.md](configuration.md)).                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Yes, with your other configuration.                                                                                                                      |
| `publisher_data/<environment>/<package>/<version folder>/`                           | `VersionStore` (`service/versions/version_store.ts`). One folder per version row; the name is derived from the version id. Write-once.                                                                                                                                                                                                                                                                                                                       | Content the catalog addresses. A folder with a row is the version's files; a folder with no row is garbage.                                                                                                                                                                                                                                                                                                            | A folder with a row: no, the version stops loading (the server re-fetches it from the version's recorded source location when it can, and refuses the version when it cannot). A folder with no row: yes.                                                                  | A version folder with no row is removed at startup (a publish that placed it and never committed, or a delete that removed the row and not the folder). A package folder that holds only version folders and has no package row is removed whole (a first publish that placed it and never committed). Folders with rows are untouched and load on first read.                                                                                                                                                                                                                                          | Yes. They are the only copy of a published version's files unless its source location can be fetched again.                                              |
| `.staging/`                                                                          | `VersionStore.stage` and `Environment.installPackage`.                                                                                                                                                                                                                                                                                                                                                                                                       | None. A download in flight.                                                                                                                                                                                                                                                                                                                                                                                            | Yes.                                                                                                                                                                                                                                                                       | The whole folder is removed when the environment is created at startup, before the first package loads, except `.placing/`: each of its markers goes only once the startup cleanup has removed its version folder or found its row, so a startup cut before then leaves the next one the marker. A staged tree is never reused: a retried publish downloads again.                                                                                                                                                                                                                                      | No.                                                                                                                                                      |
| `.retired/`                                                                          | `Environment.installPackage` and `deletePackage`, and a DuckDB connection's delete.                                                                                                                                                                                                                                                                                                                                                                          | None. The previous tree, renamed aside during a delete, or once a swap commits, and removed after it. A `<name>.duckdb-<uuid>/` entry holds a deleted `duckdb` connection's database file and its `.wal`, moved aside so a connection created again under that name starts empty; while the move is unfinished (the file was open, as on Windows) the entry holds `pending-move.json`, naming the files still to move. | Yes, except an entry holding `pending-move.json`: it is the only record that the file at the connection's path is the deleted database; and a package's tree that a delete whose rows' delete failed could not put back (its rows remain), which the next start puts back. | Removed at startup with `.staging/`, except entries holding `pending-move.json`: before any connection opens, each such move is finished and its entry removed. One that still cannot finish is kept and run before the path is next opened; after three failed tries an open of the path is refused (`503` `CONNECTION_UNRECOVERABLE`) until the file is removed or the server restarts.                                                                                                                                                                                                               | No.                                                                                                                                                      |
| `.temp_<hash>/` and `.temp_<hash>.zip`                                               | `EnvironmentStore`, for a configured package's location, at boot.                                                                                                                                                                                                                                                                                                                                                                                            | None. A download in flight, and its archive.                                                                                                                                                                                                                                                                                                                                                                           | Yes.                                                                                                                                                                                                                                                                       | Removed at startup, with `.staging/` and `.retired/`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | No.                                                                                                                                                      |
| `.restoring/`                                                                        | `Environment.installPackage`. Each `<uuid>/` entry holds a `package` file naming the package and, in `tree/`, the package's previous tree, from before the candidate moves in until the install commits (then a `committed` file is written beside it and it moves to `.retired/`) or its rollback puts it back at the canonical path. A crash in that window, the candidate's load, gates and bind included, puts the previous tree back at the next start. | **The package's tree** while its entry holds one: it can be the only copy of what the package served.                                                                                                                                                                                                                                                                                                                  | No. Not while it holds a `tree/` and no `committed` file, as the tree may be the package's only tree. An entry with no `tree/`, or with a `committed` file, is garbage.                                                                                                    | Finished at startup, before `.staging/` and `.retired/` are swept: each entry's tree goes back to its package's canonical path, and the tree standing there is moved to `.staging/`. An entry with no `tree/`, or with a `committed` file (an install that committed but could not move the tree on or remove it), is removed. An install that commits a newer tree, or a delete of the package, drops the package's entries first, so none replays over it. One that cannot be finished is kept, with the canonical tree left where it stood, and tried again at the next start; the error is logged.  | Yes, while it holds an entry.                                                                                                                            |
| `.legacy/`                                                                           | `VersionStore.holdLegacy`. A package that predates versions has its tree moved here while its first versioned publish compiles, so the publish can put it back if it fails.                                                                                                                                                                                                                                                                                  | The held tree, until that publish commits.                                                                                                                                                                                                                                                                                                                                                                             | Not while a publish of that package could be running. After a crash: see the next column.                                                                                                                                                                                  | Settled at startup, before anything loads. A held tree is dropped when its package has versions (the publish committed before the crash) or when the package folder already holds a `publisher.json`. Otherwise it is put back, and the package is unversioned again, serving what it served before. Of several held for one package, the newest is the one put back.                                                                                                                                                                                                                                   | No.                                                                                                                                                      |
| `.install-records/<package>.json`                                                    | `Environment` (written outside the package folder so package content cannot plant one).                                                                                                                                                                                                                                                                                                                                                                      | The location a package was installed from; a reload trusts it as the source to fetch again.                                                                                                                                                                                                                                                                                                                            | No. A package without one cannot be reloaded from its source. Not derived from anything else.                                                                                                                                                                              | Read when the package loads.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | Yes.                                                                                                                                                     |
| `<connection>.duckdb` (and its `.wal`)                                               | The connection of that name, for a connection of type `duckdb` with a file.                                                                                                                                                                                                                                                                                                                                                                                  | **Data**: tables the connection holds, including tables a build wrote there.                                                                                                                                                                                                                                                                                                                                           | No.                                                                                                                                                                                                                                                                        | Opened by the connection. A table a crashed run was writing is whatever the crash left, and the run is `FAILED`. The next load or run of its package drops the tables the run recorded, under the reclaim's keep rules: one at an author's `name=` only if the run's manifest names it (see the recovery contract below).                                                                                                                                                                                                                                                                               | Yes, with its `.wal`.                                                                                                                                    |
| `.storage-destinations/<name>.duckdb`                                                | A storage destination of type DuckLake: the local DuckDB instance that attaches the lake's catalog and data.                                                                                                                                                                                                                                                                                                                                                 | A local session over remote state. The catalog (Postgres) and the data files (object storage) are the truth.                                                                                                                                                                                                                                                                                                           | Yes, when the destination's catalog and data are intact: it is re-attached on use.                                                                                                                                                                                         | Opened on first use.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | No; back up the catalog database and the data bucket.                                                                                                    |
| DuckDB spill (`duckdb.tempDirectory`; `.tmp` under the working directory when unset) | DuckDB, per instance. A build uses its own directory, removed with the build.                                                                                                                                                                                                                                                                                                                                                                                | None.                                                                                                                                                                                                                                                                                                                                                                                                                  | Yes.                                                                                                                                                                                                                                                                       | Not read.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | No.                                                                                                                                                      |
| A package's own `duckdb` connection                                                  | The package. In memory: it lives in the process.                                                                                                                                                                                                                                                                                                                                                                                                             | None.                                                                                                                                                                                                                                                                                                                                                                                                                  | Not applicable.                                                                                                                                                                                                                                                            | Gone. A table built into it is rebuilt by the next build, and a binding to it is not served until it is.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | No.                                                                                                                                                      |

## The store's directory

`publisher.db` is in the server root unless `store.directory` (`PUBLISHER_STORE_DIRECTORY`,
`--store-directory`) names another directory. That directory then holds `publisher.db`, its `.wal`,
`.unusable/` (the store set aside, and the journal of a set-aside) and `.unusable.lock`. Everything under
`publisher_data/` stays in the server root. The setting is for a deployment that keeps the store on a disk of
its own. Unset, the store is where it was; a set-aside's place changes for every deployment
([What a set-aside moves, and where](#what-a-set-aside-moves-and-where)).

What a start does with the directory:

- It creates the last folder of the path and nothing above it. A missing parent fails startup with
  `PUBLISHER_STORE_DIRECTORY_UNUSABLE`, because that is usually a disk that is not mounted. So does a path that
  is a file, or a folder the server's user cannot write.
- Inside `publisher_data/` one place is allowed, `publisher_data/.store`. `--initialize-storage`, a set-aside
  and every scan of `publisher_data/` leave that folder alone. Any other place inside `publisher_data/` fails
  startup with the same code.
  The disk decides what is inside: a name it reads as `publisher_data` (another letter case, on a disk that
  ignores it) is `publisher_data`, and a folder the start made there is removed again. The allowed place is
  the entry of `publisher_data/` named exactly `.store`, and not a link to another place inside
  `publisher_data/`; a link to a disk outside it works. One limit: a folder of `publisher_data/` that is also
  mounted at a path outside it (a bind mount) is not recognized, so do not name such a path.
- It moves no store. With the setting set and no `publisher.db` in the directory, startup fails with
  `PUBLISHER_STORE_NOT_MOVED` while the server root holds a `publisher.db`, or `publisher_data/` holds a
  package folder, named in the config or not: the store that describes this root is somewhere else (the server root, a path that changed, a disk that came back
  empty), and a start on an empty store would treat those folders as left over. The message names the
  directory and the move to make. A first start, with neither, creates the store. With
  `store.backend=postgres` this check does not run: the records are in Postgres.
- When both the directory and the server root hold a `publisher.db`, the directory's is used, and a warning
  (`store_also_at_root`) names the other, which is not read or changed.

Both codes are in `initError` on `/status` and in the `PUBLISHER_INIT_FAILED` line.

To turn the setting on for a server that has a store: stop the server, move `publisher.db`, its `.wal` and
`.unusable/` into the directory, set the setting, and start. To turn it off, move them back first: a start
with the setting unset, or with its variable lost, opens the server root, and a store that is not there is
then a new, empty one.

Use a local disk, never a network share: the lock that keeps a second server out is DuckDB's own lock on
`publisher.db`, and file locks on network storage are not reliable. One server per store: a second server
that names the same directory is refused on that lock, whichever root it has.

`--check` ignores the setting, as it ignores `store.backend`: it loads in a temporary root of its own.

A release without the setting ignores `PUBLISHER_STORE_DIRECTORY`, and fails its start on
`--store-directory` or the `store.directory` config key, which it does not know. Started over a root whose
store is in a directory of its own, it creates an empty store in the server root, removes version folders
that store has no row for, and its `--initialize-storage` and its set-aside take `publisher_data/.store` like
any other folder. So set the setting by its variable, and before rolling back to such a release, stop the
server and move `publisher.db`, its `.wal` and `.unusable/` back into the server root.

### What a set-aside moves, and where

With `store.onUnusable: recreate`, a store that cannot be used is set aside ([migrations.md](migrations.md)).
Each file stays on its own disk, so a move is a rename and nothing is copied from one disk to another (an
entry whose rename the disk refuses, as an overlay disk can, is copied in place):

- `publisher.db` and its `.wal` go to `.unusable/<time>/` in the store's directory;
- every entry of `publisher_data/` goes to `publisher_data/.unusable/<time>/`, but for `.unusable/` itself and
  `.store/`.

One set-aside is kept, until the next one replaces it: delete it once you have looked at it, since it takes
the disk space of a whole store and its package copies, and holds what the store held.
`--initialize-storage` does not remove it.

## The search index's file

`publisher.db.derived` sits beside `publisher.db`, in the [store's directory](#the-stores-directory), and holds what a search index was made from: one table of
rows, each owned by a package and found by a hash of everything it was made from. Two versions of a package share
the rows they have in common, and two embedding models do not touch each other's. Deleting a package deletes its rows.

It can always be made again, so nothing that happens to it stops a start or changes liveness or readiness:

- A file that does not open, or whose table has another shape, is deleted and made again.
- A file found damaged while the server runs is left where it is, and the search indexes go on in memory. An
  empty `publisher.db.derived.damaged` beside it has the next start delete both and make a new file
  (`derived_store_remade` again).
- When the file can be neither opened nor made, the search indexes are kept in memory until the next start.

Each of these logs one warning (`derived_store_remade`, `derived_store_damaged`, `derived_store_unavailable`) and
counts in `publisher_derived_store_faults_total{fault}`.

**It holds values read from your databases,** so give it the protection of `publisher.db`: keep it out of git
(`publisher.db*` in a `.gitignore` covers it), and out of a copy of the root that you share. `publisher.db` itself
holds none of these values from 0.33.0, except a doc's own text; after a rollback to 0.32.x it does again, until
the next start of 0.33.0 or later deletes them. `store.onUnusable: recreate` deletes this file and never
sets it aside.

It need not be moved with the store when `store.directory` changes: the server makes it again. A start deletes one that is
left in the server root with no `publisher.db` beside it.

## The logs store

With `PUBLISHER_LOGS_ENABLED=true` (off by default), `publisher_data/logs/logs.duckdb` holds this
server's own events, one row each, written within a few seconds of the event. Publisher owns the
file; nothing else should write to it. Anyone who can reach the server can read it, over REST and
over MCP ([security-posture.md](security-posture.md)), so turn it on only where every caller may see
every environment's activity.

| Table              | One row per                                                                                                                                                                                            |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `server.query`     | Query: the [access record](access-record.md), without `#(secure)` given values and without the error's message. The `error` column holds the error's code (`errorCode`).                               |
| `server.tool_call` | MCP tool call: the tool, its outcome and duration, the caller, and its arguments. Arguments hold what a user searched for and the queries an agent wrote; given and filter values are replaced by `?`. |
| `server.build`     | Source a materialization run built, failed, cancelled or refused.                                                                                                                                      |
| `server.build_run` | Materialization run start and finish, and each simulated build.                                                                                                                                        |

Every row carries `event_id`, `recorded_at`, the OpenTelemetry `trace_id` and `span_id` of the span
it was written in, `server_id`, and `origin` (`local`). A query an MCP tool ran has its tool call's
`span_id`. The built-in `logs` environment serves the file through its `logs` connection, with the
bundled `logs` package (`queries`, `tool_calls`, `builds` and `build_runs`) on top. Raw SQL on that
connection is refused, and the environment cannot be created, changed or deleted through the API.

The package also serves a page that shows what the server did, at
`/environments/logs/packages/logs/index.html` on the REST port. It lists the MCP tool calls,
newest first. Click one to see what it asked for (a `get_context` call's search targets and scopes,
an `execute_query` call's Malloy and model) and the queries it ran, which are the `server.query` rows
that share its `span_id`. A Summary page counts calls by tool and queries by source, and lists the
slowest calls. The page only reads.

An environment of your own named `logs` (in any case) keeps it: one `publisher.config.json`
declares, or one created over the API before this release. The built-in environment is then off,
nothing is stored, and a startup warning says so. Publisher tells its own directory from yours by
the `.publisher-builtin` file in it, and never removes or reuses files it did not put there.

- **Retention.** Rows older than `PUBLISHER_LOGS_RETENTION_DAYS` (30) are deleted at startup and
  every six hours. Only the `server.*` tables are pruned; a table in another schema of the file is
  left alone.
- **Turning it off.** Off is the default. Off writes nothing to the store and serves no `logs`
  environment; a file an earlier boot wrote stays, and so does its stored row, which is skipped.
  A collector set with `OTEL_EXPORTER_OTLP_ENDPOINT` still receives every event.
  `PUBLISHER_LOGS_PACKAGE_ENABLED=false` keeps the store and drops the package.
  `PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED=false` keeps tool calls without their arguments.
- **On restart.** The environment and its package are set up again on every boot; the file is
  opened and kept. A boot with `--init` deletes it, with the rest of `publisher_data/`.
- **Upgrades.** A newer server adds the columns it needs. An older server opens a store a newer one
  wrote when the newer one only added tables or columns. Otherwise it refuses the store, names the
  versions, and leaves the file alone; the environment is reported as a load error and the server
  still serves.
- **Safe to delete.** Yes, with the server stopped. It is recreated empty.
- **In a backup.** Only if you want the history.

## The recovery contract

A publish, a delete and a run each write more than one thing, and a `SIGKILL` can land between any
two of them. What a restart does about each gap:

| Operation                                                      | Gap                                                                                                   | What the crash leaves                                                                                                                  | What a restart does                                                                                                                                                                                                                                                                                                                                                  | A retry                                                                  |
| -------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| Publish                                                        | After the download, before the placement                                                              | A tree in `.staging/`                                                                                                                  | Removes it                                                                                                                                                                                                                                                                                                                                                           | Publishes: 200, and a version                                            |
| Publish                                                        | After the placement, before the commit                                                                | A version folder with no row (and, for a new package, a package folder with no row)                                                    | Removes the folder                                                                                                                                                                                                                                                                                                                                                   | Publishes: 200                                                           |
| Publish of a package's first version, over an unversioned tree | After `holdLegacy`, before the commit                                                                 | The unversioned tree in `.legacy/`, the package folder gone                                                                            | Puts the tree back; the package serves its old content                                                                                                                                                                                                                                                                                                               | Publishes: 200, and the tree is held again                               |
| Publish                                                        | After the commit, before `dropLegacy`                                                                 | The version row and folder, and the held tree in `.legacy/`                                                                            | Drops the held tree                                                                                                                                                                                                                                                                                                                                                  | The same publish again is a 200 no-op                                    |
| Publish                                                        | After `dropLegacy`                                                                                    | The version, committed                                                                                                                 | Nothing to do                                                                                                                                                                                                                                                                                                                                                        | A 200 no-op                                                              |
| Publish                                                        | After the commit, before the end of the publish                                                       | The version, committed, with the package's description (written inside the commit transaction)                                         | Nothing                                                                                                                                                                                                                                                                                                                                                              | The same publish again is a 200 no-op                                    |
| Delete a version                                               | After the row is deleted, before the folder is removed                                                | A folder with no row                                                                                                                   | Removes the folder                                                                                                                                                                                                                                                                                                                                                   | The version is gone: 404                                                 |
| Delete a package's last version                                | After the version row and the package row are deleted (one transaction), before the folder is removed | The version folder, with no rows                                                                                                       | Startup removes a package folder that has no rows and holds only version folders. The package is gone; nothing reports an error                                                                                                                                                                                                                                      | A delete answers 404; publishing the version again creates the package   |
| Delete a package's last version                                | After the package row is deleted, before the package folder is removed                                | At most an empty package folder                                                                                                        | Nothing is served; the package is gone                                                                                                                                                                                                                                                                                                                               | The package is gone: 404, and a publish of the name starts it again      |
| Run                                                            | After the `PENDING` row                                                                               | A run record in `PENDING`                                                                                                              | Marks it `FAILED`                                                                                                                                                                                                                                                                                                                                                    | A new build is accepted                                                  |
| Run                                                            | After `MANIFEST_ROWS_READY`, before `MANIFEST_FILE_READY`                                             | A run record in `MANIFEST_ROWS_READY` whose manifest nothing serves                                                                    | Marks it `FAILED`. When its package next loads or runs, drops each table the run's manifest names that no committed run, loaded copy or registered manifest names, one at an author's `name=` included. What serves under each name is whatever the swap left there: see [What a name serves after an interrupted run](#what-a-name-serves-after-an-interrupted-run) | A new build is accepted                                                  |
| Run                                                            | After `MANIFEST_FILE_READY`                                                                           | A settled run                                                                                                                          | Nothing to do                                                                                                                                                                                                                                                                                                                                                        | A new build is accepted                                                  |
| Run                                                            | Between the swap of one target onto its served name and the build of the next                         | A run record in `PENDING`; the first target's name holds this run's table, the next target's the previous build's                      | Marks it `FAILED` (`RUN_INTERRUPTED`, retryable). Each name keeps the table it holds, so the two serve rows of different builds until a later run commits ([below](#what-a-name-serves-after-an-interrupted-run)). A standalone run is then resumed: the first target kept, the next built, one commit ([A run resumed on boot](#a-run-resumed-on-boot))             | A new build is accepted; a forced one makes every target one build again |
| Run                                                            | Between the two renames of a swap, off Postgres and DuckDB                                            | No table at the served name, the previous one at `<name>_o`, the new one under its staging name; the target `swapping`                 | Standalone: at the package's next load or run, puts the previous table back under its name and drops the staging table. Host-instructed: recorded in the target's `owes`, settled by the host's re-send. The target `failed`                                                                                                                                         | A new build is accepted                                                  |
| Run                                                            | After a delta's range is recorded, before its statement                                               | The table as before the run; the target `building` with its `deltaRange`                                                               | Marks the run `FAILED` (`RUN_INTERRUPTED`); the repair finds nothing running and records the target `failed`                                                                                                                                                                                                                                                         | A new build applies the delta once: no key twice                         |
| Run                                                            | After an extract generation is written, before the manifest                                           | The generation's table, which no manifest names; the target `swapped` with its entry                                                   | Marks the run `FAILED` (`RUN_INTERRUPTED`); the generation is reclaimed as any unrecorded one is                                                                                                                                                                                                                                                                     | A new build writes a later generation                                    |
| Run                                                            | `SIGTERM` while a build statement runs                                                                | Nothing active: the shutdown aborted the run, waited for it to unwind, and recorded it ([A run and a shutdown](#a-run-and-a-shutdown)) | Nothing to do: the run is `FAILED` "Interrupted: the server shut down" (`RUN_INTERRUPTED`, retryable)                                                                                                                                                                                                                                                                | A new build is accepted                                                  |

Three invariants hold after any of these: nothing half-made is served (a table is served whole or
not at all, and a publish or a delete is committed or not), `.staging/` and `.legacy/` are empty, and
every version folder has a row. A run's tables are the exception to "committed content only": a
table an interrupted run already swapped into place serves its rows, as
[below](#what-a-name-serves-after-an-interrupted-run) says. The crash matrix asserts each recovery
in this table. "A new build is accepted" holds once the run is settled; from 0.28.0 an interrupted
standalone run that recorded the tables it builds is first resumed when its package next loads
([A run resumed on boot](#a-run-resumed-on-boot)), and until the resume settles it holds the
package's run slot like any run, so a new build answers 409 naming it.

A run killed before `MANIFEST_ROWS_READY`, while it builds, has no manifest. Its Publisher-named
tables are dropped the same way, under the same keep rules. A table at an author's `name=` is kept:
the run may have been killed before its ownership check, so the name may hold a table it never wrote.

Two more keeps apply to every interrupted run. An orchestrated run's tables are its host's, and are
never dropped. A table whose name any loaded copy of any package in the environment is bound to is
kept, whatever connection that copy's table is on: a name does not say where its table is, so the
reclaim keeps by name alone. Such a table stays recorded on the run, and the reclaim of swept runs does not try it again. A `scope: version` version's archive or delete drops it once nothing binds the name. A table at an author's exact `name=` belongs to a `scope: package` version, and only the delete of the package, or of its last version, can drop it: while the table carries this package's mark for the place it is in ([Whose table it is](materialization.md#whose-table-it-is)). Until that delete the package's table stays, unless a later build writes that name again or an operator drops it. A table there without that mark is kept and logged, whatever the run recorded.

### What a name serves after an interrupted run

A run builds each table aside and then swaps it onto the name it serves under, one table at a
time. An interrupted run (killed, or interrupted by a shutdown) has committed no manifest, but the
swaps it finished are not undone, so the previous good build does not always serve under every
name:

- **A name the run never swapped** still holds the previous good build's table, and serves it.
- **A name the run swapped before it stopped** holds the interrupted run's table, and serves its
  rows, though no committed run names them. The names it had not reached yet still hold the
  previous build's tables, so a downstream table can serve rows built from another upstream than
  the one served beside it, and the package's bound manifest still describes the previous build.
  They stay so until a later run of the package rebuilds them and commits.
- **A name the run was swapping when it stopped.** On Postgres and DuckDB a swap is one
  transaction, so the name holds one table or the other. Elsewhere (BigQuery, Snowflake, MySQL,
  Trino, Databricks, SQL Server) the served table is renamed aside to `<name>_o<run>` first (a
  backup name of that run's own), so a kill between that rename and the next leaves **no table at
  the name**. From 0.28.0, for a standalone run, the package's next load or run puts the previous
  table back from that backup (and drops the interrupted run's table, should it already hold the
  name): the previous good build serves again, never the cut-short one
  ([below](#what-a-run-records-as-it-builds)). For a host-instructed run, the name stays as the
  kill left it until the host re-sends the instruction, which settles it first. Before 0.28.0, the
  name stayed empty until the next build of the source.

### What a run records as it builds

From 0.28.0 a run records each table it builds in the run store's `materialization_targets` (a
table in `publisher.db`, or in the [catalog on Postgres](#a-catalog-on-postgres)), one row per
table, keyed by the run, the source entity and the table. Every table the run means to build is
recorded `planned` before it builds any, and each later phase is written **before** the warehouse
step it guards, so a row never says less than the warehouse may hold:

| Phase      | Written before                                                                       | What the warehouse may hold                                                                                           |
| ---------- | ------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------- |
| `planned`  | the run's first build                                                                | Nothing of this run's                                                                                                 |
| `building` | the staging table's first statement; a delta's script; an extract generation's write | A staging table (its name in `stagingTableName`), part of a delta, or part of a generation; a statement may still run |
| `built`    | the swap                                                                             | A complete staging table whose contract was read                                                                      |
| `swapping` | the swap's first statement                                                           | Either table under the served name; off Postgres and DuckDB, possibly none, with the previous one at `<name>_o`       |
| `swapped`  | nothing more (written once the table is in place, with its manifest entry)           | This run's table under the served name                                                                                |
| `failed`   | nothing (written once the build stopped)                                             | The previous table under the served name; this run's, if the build failed after its swap                              |

A phase that cannot be written stops the build before its step: the build fails, its staging table is
dropped and the previous table keeps serving. A delta also records the range it applies
(`deltaRange`) and its generation in `building`. `swapped` and `failed` are written best-effort,
since the step they follow has already happened. `get-materialization` answers the run's rows as
`targets` (a host-only field). A run's rows go with its record. A row's `started_at` is written on its
first `building` and never again. Its `updated_at` also moves on each renewal of the run's lease while
the row is `building`, `built`, `swapping` or `parked`. That renewal is a heartbeat: it shows the process
is alive and holds the run, not that the statement is advancing
([materialization.md](materialization.md#telling-a-slow-build-from-a-stuck-one)).

Each target's `statementHandles` say where its statements run: its connection, the run's tag
(`publisherRun`, which every build statement carries as a BigQuery job label, a Snowflake
`QUERY_TAG` property and a Postgres `application_name`, see [query-metadata.md](query-metadata.md)),
and on Postgres the backend (`pid` and `backend_start`) each statement ran on, recorded before the
statement is sent.

A build writes its staging table under a name of its generation's own, `<name>_<address,
8 characters>g<generation, base 36, 3 characters>`, 13 characters as the name before
generations was, so the staging table a crash left for generation `g` is never the one generation
`g+1` writes.

**The build stamp.** Every stored table carries, in its ownership mark (its comment, or a BigQuery
table's description), the build that wrote it:
`build=<address, 12 characters>:<generation>[:r][:h][:t<seconds>][@<run>]`: `:r` for a full rebuild of an
incremental table, `:h` for a build a host instructed, and `:t` the time the stamp was written, in
seconds since the epoch, base 36 (at or before the build's `builtAt`). It is written on the staging table before the swap,
so the rename carries it, and again with the mark after every build, a delta included. On Postgres
the staging table's stamp is written in the same statement string as its `CREATE TABLE … AS`, which
Postgres commits as one transaction, so no crash leaves a complete staging table unstamped. On every
other dialect it is written by the next statement, so a process that dies between the two leaves an
unstamped staging table, which no repair can tell from another runner's build: it stays, reported
in its target's `owes`, until an operator drops it or a build of that generation replaces it. A release
before 0.28.0 reads a mark with a stamp as no mark at all; 0.28.0 is a release you do not roll back
from ([upgrading-to-0.28.md](upgrading-to-0.28.md)).

**Generation marks.** From 0.30.0, `publisher.db` (or the catalog on Postgres) also keeps, in
`stored_generation_marks`, the highest generation any run of a package recorded at each address,
written with the run record that names it. Deleting a run, archiving a version or deleting a
package removes run records but not the tables they wrote, so a standalone run mints its next
generation past the mark and past the stamp on the table it is about to build, as well as past its
run records ([stored-generations.md](design/stored-generations.md), W5). Only an environment delete
removes marks. A release before 0.30.0 ignores the table.

**One actor per table.** Only one actor ever changes a stored table, its backup or its staging
table, so no two runners settle the same table at once:

- A **host-instructed** run's tables are its host's. The host sends one placement of an instruction
  at a time, and that placement, the re-send, is the only actor that settles what an interrupted
  run left at the table (below). The runner the interrupted run was on changes nothing there.
- A **standalone** run is single-replica: its own repair settles what it left.

Each swap moves the served table aside to a backup name of its own run (`<name>_o<11 hex
characters of the run's id>`), so no two swaps share one. A table found under the backup name
every swap shared before 0.28.0 (`<name>_o<address>`) is reported in `owes`, and put back only
when the name is empty.

**The repair.** The first time a package loads or runs after one of its runs was failed as
interrupted (`RUN_INTERRUPTED`, retryable), before anything of that run is reclaimed, each of its
targets left `building`, `built` or `swapping` is repaired, then recorded `failed` (a target a
settle left recorded as parked is finished first, [below](#a-settle-stopped-between-its-two-renames)):

- `building`: the statements the run left running are found by what the target recorded and
  cancelled (a Postgres backend by its pid, start and `application_name`; BigQuery jobs by their
  `publisher_run` label, in the connection's location; Snowflake queries by their `QUERY_TAG`). A
  cancel that cannot be confirmed (MySQL, Trino, Databricks or SQL Server, a BigQuery connection
  with no location, a read that fails) leaves the target owed, and the next load or run tries
  again. A cancel stops only that run's own statements, so it is done for either kind of run.
  On BigQuery the connection's account needs `bigquery.jobs.listAll` on the project its jobs run in
  (`roles/bigquery.resourceViewer` grants it; `roles/bigquery.user` does not), because the lookup
  reads `INFORMATION_SCHEMA.JOBS_BY_PROJECT`. It reads the jobs created since a day before the run,
  and at most the last 7 days, and that read counts against the connection's `maximumBytesBilled`. A
  refused lookup is logged with BigQuery's `reason` (`accessDenied`, say), and until one succeeds
  the run stays `FAILED` and is not resumed.
- **A host-instructed run**: nothing else. No table is renamed, parked, restored or dropped. What
  the run left (its staging table, its backup, a table under the shared pre-0.28.0 backup name) is
  recorded in the target's `owes`, for the host's re-send to settle.
- **A standalone run**, `swapping`, off Postgres and DuckDB: the cut swap is settled as a re-send
  settles one (below), the run itself settling: an empty name gets the backup back; the run's own
  build at the name is kept, its backup dropped, only when a committed manifest names it, and
  otherwise is parked under a scratch name only that run uses (`<name>_r<11 hex characters of
the run's id>`) while the backup is put back, then dropped.
- **A standalone run**'s staging table is dropped only once its cancel is confirmed and its stamp
  names that run (`build=…@<run>`). One no stamp proves is the run's stays, the repair stays owed,
  and the target reports it in `owes`.

**A re-sent instruction.** A host's instruction for the same generation of the same address into
the same table as a build that already happened builds nothing: the entry a run on this server
recorded for it (`swapped`) is committed again, while the table's stamp still names that build, or,
on a server with no such record, the entry is read back from the table its stamp proves. Either
carries `reused: "already_built"`. A table dropped since builds again, one a newer generation
rebuilt is refused (`fence_stale`), and an incremental table only its stamp proves is rebuilt in
full, since its boundary cannot be proven from the table, with the time its stamp was written as its `builtAt`. Only a host-instructed
build proves a re-send: a standalone run mints generations from its own run store, which can meet a
host's numbers, so neither its record nor a stamp without `:h` is ever taken for one; nor is a
standalone run taken for a re-send. A source over a stored table this run built (rather than one it
answered "already built") builds again, since its table was built over the earlier copy, and a
source answered "already built" is read by the run's downstreams as a table built in the run is.
A re-send that finds a swap cut short at its table (only where the swap renames aside, so never on
Postgres or DuckDB) adopts nothing, and settles it first, whichever generation the cut was at. It
finds each cut's backup through the run that cut it: the run the table at the name is stamped by
(the staging table renamed in carries it); when the name is empty, the run the staging table of
its generation, or of the one before, is stamped by; and the runs whose targets owe a backup at the
table. Then, with the repair's own reading of "committed" (a committed run of this server, or a
host's registered manifest):

- an empty name gets a backup back, so the name is never left empty;
- the table at the name is a committed build of the source (the cut build, or one built since): a
  backup beside it, an older copy, is dropped;
- it is the cut build and is not committed: it is parked under the re-sending run's scratch name,
  the backup put back, and the parked copy dropped (put back under the name if the restore fails);
- whether it is committed cannot be read, the table at the name is neither a committed build of
  the source nor the cut build (only a table whose stamp names the cut build is ever moved), or a
  step fails: the re-send is refused, retryably (`cut_swap_unsettled`), and builds nothing.

A backup it settles is struck from what earlier targets owe. What it could not settle is reported
in its target's `owes`; a copy it parked and could not drop is dropped by the next re-send of that
table.

**A settle stopped between its two renames.** Parking the cut build and putting the backup back
are two renames, so from 0.28.1 a settle (a re-send's, or a standalone repair's) records both names
on its own target before the first: the target is kept in the store as `parked`, its `owes` naming
the scratch name and the backup, and `get-materialization` answers it as `swapping`. The record is
cleared once both renames are done or undone. A server that stops between them leaves the name
empty, and the first load or run after its boot finishes the settle from that record, for either
kind of run, since the one actor that may change the table had already decided it: an empty name
gets the backup back and the parked copy is dropped; a name already filled again leaves the
parked copy dropped, or both copies owed when the backup still stands beside it. An empty name whose
backup is gone is left, both owed: whoever took the backup may be between the renames of its own swap, so the uncommitted parked copy is not put in over it. The name stays empty until the next build of the table fills it (a host's re-send, or the next standalone run), and the next load then drops the parked copy. Each step reads what
exists first, so running it again changes nothing. A record is kept only while its run's target is
open: a settle refused while the server ran fails its run, whose re-send settles the name as any
cut. Rolling back to 0.28.0 before that first load leaves the settle unfinished.

**A delta from an outgrown ledger.** A delta's boundary names the build it describes (the ledger's
`builtGeneration`). When the table's stamp names a newer build at the same address (a reseed or a
delta landed whose manifest never reached the ledger), the table is rebuilt in full instead
(step reason `table_rebuilt_since_ledger`), so a delta never writes a key twice across runners. A
stamp that cannot be read is not trusted either: the table is rebuilt in full (step reason
`table_unreadable`). A boundary written before 0.28.0 names no build and is not guarded, but none is
read for a 0.28.0 table: 0.28.0 re-addresses every stored table, so each is rebuilt in full once on
upgrade, and that build's boundary names it.

A clean stop closes `publisher.db` last, which checkpoints it, so after one the store has no `.wal`
(#2345, `cor_wal_loss.integration.spec.ts`). A crash or a SIGKILL still leaves one, which the next boot
replays, logging `store_not_closed` and counting `publisher_store_opens_total{previous_close="unclean"}`.
A copy taken from a running server, or after a crash, still needs the `.wal` with it. A boot cannot tell a copy that left the `.wal` behind from a store that was closed: both open with no log to replay and count as `previous_close="no_wal"`, so the copy restores whatever it held without the commits that lived only in the log.

Such a boot is refused when the package files say what the store lost (from 0.27.0; 0.26.2 booted
and reported it). The files under `publisher_data/` are not in the log, so a package folder the store
has no row for is the trace of the lost commits. When the boot finds folders that cannot be one
crashed first publish (an environment folder with no row, more than one versioned package folder, a
folder with more than one version, or any versioned one after an open with no `.wal`), it logs
`store_rows_missing` at error level, prints `PUBLISHER_INIT_FAILED` naming the folders (the first ten,
and how many more) and the ways to recover, and exits with code 1, without serving. It refuses before
the crash cleanup runs and before anything an interrupted write left aside (under `.creating/`,
`.deleting/`, `.retired/`) is settled, so no folder is removed or moved. `publisher.db` itself is opened,
migrated and closed as on any boot, so the next boot is refused again until one of the fixes below is
made, and a backup to restore is the one taken with its `.wal`, not what the refused boot left. A
package folder in the layout before versions (a `publisher.json` at its top) is not counted unless its
environment has no row either: deleting a package that failed to load keeps that folder, so it is no
sign of a loss. The check runs only on a catalog in `publisher.db`; a [catalog on
Postgres](#a-catalog-on-postgres) has no such log to lose.

A configured package's folder is not counted on a boot that publishes it again from the config,
unless it holds more than one version folder: that publish places one and takes over the folder, so
any other version in it was published through the API and its row is what the store lost.

A publish answers only once its version is flushed to disk. Each file and folder of the version is flushed
where it was staged, then renamed into place, and the folders that name it are flushed before the row's
transaction, so a power loss after the answer does not leave a version with files cut short. A flush
that fails (a disk error, a full disk) fails the publish, with nothing committed. On Windows, and on a
file system that flushes files but not folders, only the files are flushed: a power loss just after the
answer can still take the version's folder or a file's name, and the version is then missing, or missing
files, though its row is there. The flush counts toward
`packageLoad.timeoutMs`. On macOS under Node it reaches the platter, which takes about 1 to 2 ms a file, so
a package of thousands of files publishes seconds slower there. A `.git` folder in the package is not
flushed: nothing reads it.

The packages an environment is created with (the `packages` of a `POST /environments`), and a reload of such
a package from its location, are flushed the same way before they are put in place, and a flush that fails
fails the request and changes nothing. Before 0.32.1 they were not flushed: a power loss soon after either
answered could leave a CSV with fewer rows, which the next boot served without an error.

Ordinary writes are ordered so that a crash part way through one never reads as a loss. A publish
marks the version folder it places (`<env>/.staging/.placing/<pkg>/<version>`) until its row commits.
The marker reads `placing` until just before the row's transaction and `committing` from then on.
Each record a boot reads this way (both states of the marker, a create's `.create.json`, a package
delete's intent) is written to a temporary file, flushed, renamed into place and its folder flushed,
all before the transaction it guards; the `placing` marker, before the folder is renamed into place. A
`placing` folder is provably uncommitted, so the boot removes it. A `committing` folder with no row is
removed only after an open that replayed a `.wal`, whose rows say what committed; after an open with
no `.wal` it may be a commit the store lost, so the boot is refused (`recovery_unsettled`, a
committing marker; see below), the folder kept. That holds for a further version of a package the store still has too.
An environment created through the API mounts its packages under `publisher_data/.creating/` until
its row is written, and keeps that stage until its packages' rows are. Each create has a stage of its own,
`.creating/<env>-<id>/`. Just before its row it records there its id, the id of the row it writes, and
the packages it staged (`.create.json`): a boot that finds that row moves in what is still staged and
registers every package the record names that is in place, the ones the create had already moved in
too. A stage whose record names another row, such as one a failed create left before a later create
of the same name succeeded, is never settled into that environment: it is judged as a create with no
row. A delete of an environment or a versioned package moves its folder aside
(`publisher_data/.deleting/`, `<env>/.retired/`) before its rows go. If the rows' delete fails, the
folder is put back at once. A delete cut by a crash before its rows went is put back at the next boot (an
environment's without the packages its delete had already deleted: it deletes each package, failing
closed, before its own folder goes aside),
and so is the package of an environment create cut after its row was written. An environment delete marks its folder aside (`.delete-committed`) once
its row is gone, so a folder a failed remove left is removed at the next boot whatever the log. A
create's stage with a record and no row is removed only after an open that replayed a `.wal`; after
one with no `.wal` the boot is refused (`recovery_unsettled`), and so is a delete's folder whose row is
gone with no such mark. A package delete
writes its intent (`<env>/.staging/.deleting/<pkg>`, naming its `.retired/` entry exactly as
`<pkg>-<id>`, flushed to disk with its folder before anything moves) before its folder
goes aside, and removes it once its rows' delete commits or the folder is back; a boot settles each
intent left by the rows, and the sweep keeps it and its entry until then. From the move aside to the
rows' delete, a further version's publish cannot place a folder in a fresh `<pkg>/`.

Recovery destroys only what is provably uncommitted. Before settling anything an interrupted write left
aside, the boot decides whether each leftover can be settled safely. When one cannot, it keeps every
byte, logs `recovery_unsettled` at error level, prints `PUBLISHER_INIT_FAILED` naming each path, its
kind, why, and the steps that settle it, and exits with code 1 without settling anything. A refusal is
expected after a clean restart too: a clean stop leaves no `.wal`, so the rows no longer say what a
write cut earlier committed. A clean stop with no write under way leaves no leftover of any kind. The
kinds, and the exact steps for each (the message names the real paths):

- **committing marker** (`<env>/.staging/.placing/<pkg>/<version>`): a publish reached its row's
  transaction, and the store, opened with no `.wal`, has no row for the version. Restore
  `publisher.db` together with its `publisher.db.wal` from the same backup and start again. Without
  that log: if that publish had answered success, move `<env>/<pkg>/<version>/` out of
  `publisher_data/`, remove the marker, start, and publish it again from the moved copy; if it had
  not, remove the folder and the marker; then start again.
- **package delete intent** (`<env>/.staging/.deleting/<pkg>`, naming `<env>/.retired/<entry>`):
  - its rows remain and `<env>/<pkg>/` was made again while the folder was aside: keep the copy to
    serve, either by moving `.retired/<entry>` out of `publisher_data/`, or by moving `<env>/<pkg>/`
    out and then `.retired/<entry>` to `<env>/<pkg>/`; remove the intent; then start again.
  - its rows remain and the intent cannot be read (torn, or never flushed), so which folder it set
    aside is unknown: if `<env>/<pkg>/` is absent, move the package's folder from
    `<env>/.retired/<pkg>-<id>/` back there (if there are several, the newest); if it is present, keep
    the copy to serve and move the others out of `publisher_data/`; remove the intent; then start
    again.
  - its rows are gone after an open with no `.wal`: restore `publisher.db` with its `.wal` and start
    again. Without that log: if that delete had answered success, remove `.retired/<entry>` and the
    intent; if it had not, move `.retired/<entry>` out of `publisher_data/`, remove the intent, start,
    and publish the package again from the moved copy; then start again.
- **create record** (`publisher_data/.creating/<env>-<id>/`, holding `.create.json`):
  - the create reached its row, which the store, opened with no `.wal`, does not have; or its record
    is missing or cannot be read while a row of its environment's name exists: restore `publisher.db` with its `.wal` and start again. Without that log: if that
    create had answered success, move the package folders in the stage out of `publisher_data/`,
    remove the stage, start, create the environment if it is not listed, and publish them again from
    the moved copies; if it had not, remove the stage; then start again.
  - not refused: a stage that holds no package folder and whose record names a row no environment
    has (a finished create whose stage could not be removed, its environment deleted since). It
    holds nothing to lose, and the boot removes it.
  - a package is both staged and already in `publisher_data/<env>/`: for each, keep the copy to serve,
    moving the other out of `publisher_data/`; then start again.
- **environment delete folder** (`publisher_data/.deleting/<env>-<id>/`):
  - its row remains and `publisher_data/<env>/` was made again: keep the copy to serve, either by
    moving the set-aside folder out of `publisher_data/`, or by moving `publisher_data/<env>/` out (the
    next start puts the set-aside folder back); then start again.
  - its row is gone after an open with no `.wal`, and it holds no `.delete-committed`: restore
    `publisher.db` with its `.wal` and start again. Without that log: if that delete had answered
    success, remove the folder; if it had not, remove the folder, start, and, to keep the environment,
    create it again and publish its packages from where you publish them (the folder holds none of
    them: the delete deleted each package before it set the folder aside).

On Windows a folder with an open handle cannot be renamed. There the move aside falls back to the
remove in place, after the rows, that earlier releases did. That keeps these crash windows open:
a crash or a failed remove there can still leave a folder no row names, and the next boot is then
refused. The fallback is safe, since a refused boot keeps every package folder, but recovery is by hand (see
below). The check never reads a dot-named folder. A check that
cannot read the store does not refuse the boot, which may be a passing failure: it logs
`store_rows_check_failed` at warn and skips the crash cleanup of folders no row names for that
process, so none is removed.

To recover, stop and do one of these:

- **Restore** `publisher.db` together with its `publisher.db.wal`, from the same backup, and start
  again.
- **Publish again.** Move each named `publisher_data/<env>/<pkg>/` folder to a place outside
  `publisher_data/`, start the server, create each environment the message names as missing, and
  publish each version from its `<copy>/<version>/` folder. Move the whole folder: a publish of a
  package with no version rows takes over the package's folder, moving it aside and removing it once
  the publish commits, so a version left in it is gone.
- **Discard** them: start once with `--initialize-storage` (`PUBLISHER_INITIALIZE_STORAGE=true`),
  which wipes the store and every package copy under `publisher_data/` and boots from
  `publisher.config.json`. Nothing created through the API survives it.

A named package in the layout before versions (named only when its environment has no row) has its
`publisher.json` directly under `<copy>/` and no `<copy>/<version>/` folders. Publish it from
`<copy>/` itself. If that `publisher.json` has no `version`, or one that is not semver, set one (for
example `"1.0.0"`) first: a publish without one is refused with `PACKAGE_VERSION_MISSING`, and one with
a non-semver `version` with `PACKAGE_VERSION_INVALID`.

What the boot does not catch:

- One package folder holding one version, after an open that replayed a log (`previous_close` `unclean`),
  in an environment the store still has. A first publish that crashed before its commit leaves the
  same trace, so it is not refused, and the crash cleanup removes the folder as before.
- A package whose first versioned publish replaced a tree in the layout before versions, committed,
  and stopped before it dropped the old tree it held in `<env>/.legacy/`. The refusal touches neither,
  but once the boot goes ahead the crash cleanup puts that old tree back in the package's place, as
  after any crash, so move the version folders aside first.

### A run resumed on boot

From 0.28.0 a **standalone** run that a crash, a `SIGKILL` or a shutdown interrupted
(`RUN_INTERRUPTED`), and that recorded the tables it builds, is resumed when its package next
loads, once the repair above has settled what it left. The resume is a new run, linked both ways:
`metadata.resumeOf` on it, `metadata.resumedBy` on the interrupted run. A new run rather than the
same one revived, because the interrupted run's record is settled (`FAILED` is final, and may
already have been read), and because everything a run names in the warehouse (its run tag on each
statement, its backup and scratch names) stays one run's, so a statement of the first attempt
whose cancel was not confirmed is never taken for one of the resume's. It takes the interrupted
run's own options (its version, `sourceNames`, `forceRefresh`, `reseed`, trigger). For each table:

- **swapped** by the interrupted run: kept, while the table's build stamp still names that build
  and the resume builds the same generation of the same address into the same table. Its entry is
  committed again, marked `reused: "resumed"`, with its `builtAt`. A table rebuilt or dropped since
  is built again.
- **left `building`, `built` or `swapping`**: settled first by the standalone repair, then built.
  A run whose repair is still owed (an unconfirmed cancel, a cut swap that could not be settled)
  is not resumed yet; it is offered again at the next load.
- **anything else**: built.

A run is resumed at most once. A resume that is itself interrupted is recorded
`RUN_INTERRUPTED_REPEATEDLY`, with `errorRetryable` `false`, and is not resumed; one that fails
ends `FAILED` as any run does. Neither is a host-instructed run: its tables are its host's, and
the host's re-send is the one actor that settles them, so its record gains
`metadata.resumeSkipped: "host_instructed"` and nothing else. An interrupted run is not resumed
either when a later run of its package and version was created (`superseded`), when it recorded no
table (`nothing_recorded`), or when the resume cannot be created, for example its version is no
longer `latest` (`refused`). Any later run of the same package and version supersedes it,
whichever sources that run built: the rule is conservative, and a source the later run did not build
is rebuilt by the next run of it. A run the scheduler fired resumes as a scheduled run; a fire that
meets the resume is held behind it, as behind any run. Nothing is resumed once a shutdown has begun: a resume not yet being created is left for the next
boot, and one whose create the shutdown stops is not recorded as refused.

`materialization.resumeOnBoot` (`PUBLISHER_MATERIALIZATION_RESUME_ON_BOOT`,
`--no-materialization-resume-on-boot`) turns it off: an interrupted run then stays `FAILED`,
retryable, as before 0.28.0. The crash matrix's resume rows
(`crash_matrix_resume.integration.spec.ts`) kill a run mid-target, mid-swap, after its last swap,
while its resume is created, and a second time while the resume builds, on DuckDB and on Postgres.

### A kill after one store write of a run, a bind, a drop or a clean-up

The rows above hold a run at its statuses. These hold a server once one write to the store, or one
`DROP TABLE`, has returned, kill it there and start it again.

| Step            | Killed once                                                 | What a restart leaves                                                                                                                              | Again                                                            |
| --------------- | ----------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| A run's claim   | its row holds the package's slot                            | The run `FAILED` (`RUN_INTERRUPTED`), not resumed (`resumeSkipped: nothing_recorded`). The previous build's table answers                          | A new build commits                                              |
| A run's claim   | it recorded the tables it writes (`writesTables`)           | The same                                                                                                                                           | A new build commits                                              |
| A run's commit  | its manifest is recorded (`MANIFEST_ROWS_READY`)            | The run `FAILED` (`RUN_INTERRUPTED`), its manifest still on its record. One resume keeps the table the run swapped in, builds nothing, and commits | A new build commits                                              |
| A run's commit  | it is `MANIFEST_FILE_READY`, before anything is bound again | The run stays committed, nothing is resumed, and its table answers                                                                                 | A new build commits                                              |
| A host's bind   | the version's row names the manifest                        | The restart binds the manifest from the row, and the table it names answers                                                                        | The same bind answers 200 and changes nothing                    |
| A host's bind   | the version's binding row is written                        | The same                                                                                                                                           | The same bind answers 200 and changes nothing                    |
| A caller's drop | the table is dropped (no run's record named it)             | The table is gone, and the package answers live                                                                                                    | The same drop answers 404 `TABLE_NOT_FOUND`; a new build commits |
| A clean-up      | a package's delete has dropped the first of its two tables  | The package, its version and its run's record stay. The record still names both tables. The source whose table is gone answers live                | The same delete drops the other table and removes the package    |

`crash_matrix_store_writes.integration.spec.ts` asserts each row, on DuckDB and, with a Postgres server, on
a Postgres warehouse with the catalog on Postgres.

## Run leases and stops

A run holds a lease in `publisher.db` (`materializations.lease_owner`, `<hostname>:<pid>:<bootId>`, and `lease_expires_at`). Its process renews it every 30 seconds, and it is valid for two minutes. A periodic sweep marks `FAILED` a run whose lease has expired and that no run in this process tracks, which frees its slot without a restart. A process killed mid-run is the case it covers on a store that outlives the process.

`POST …/materializations/{id}:stop` aborts a run in this process, and the run records `CANCELLED` itself as it unwinds. Until then it keeps its slot, so a second build of the package is refused: a statement already in the warehouse runs to completion, and freeing the slot early would let two builds share staging tables, or record `CANCELLED` on a run whose commit then lands. A stopped run still running after 10 seconds is logged, and keeps its slot.

The lease guards only its own renewal: a run's status writes are conditional on its status, not on `lease_owner`. That is safe while one process opens a store (DuckDB's file lock). A reconciler in another process, as the v1 plan describes, first needs every status write to check the lease.

## A run and a shutdown

A graceful shutdown (SIGTERM, Ctrl+C, the memory governor's stuck exit, or the composition root's `shutdown()`) stops the runs in flight in this process before it closes `publisher.db`:

1. As the shutdown begins, the scheduler stops, so no scheduled build starts.
2. With `shutdown.runDrainSeconds` above `0`, the shutdown waits up to that long for the runs to finish on their own. A run that finishes commits as usual. The default, `0`, skips the wait.
3. Every run still in flight is aborted, as a stop aborts one, so its in-process cancel fires: a BigQuery job's cancel, a Postgres cancel, a DuckDB interrupt. The shutdown waits up to `shutdown.runCancelSeconds` (10 seconds by default) for each to unwind. A run that unwinds records `FAILED` with `Interrupted: the server shut down`, `metadata.errorCode` `RUN_INTERRUPTED` and `metadata.errorRetryable` `true`, never `CANCELLED`, which says someone asked for it to stop: a host may build it again. A build that begins after the abort, and a create whose run had not started, record the same.
4. The listeners, the worker pool and the store then close as before.

A run still unwinding when the wait ends (a statement whose driver ignores its cancel, such as MySQL or Trino) is left active, and the next boot fails it with `Interrupted: the server restarted during this run`, the same code, and `errorRetryable` `true`. So does the lease sweep, for a run whose lease lapsed. The tables a run interrupted either way wrote are dropped the next time its package's build plan is derived, under the keep rules above.

Give the process time to do this. The runs' waits begin with the shutdown and run beside the listeners' drain, and the graceful-close wait follows both, so a shutdown takes about

```text
max(shutdown.drainDurationSeconds, shutdown.runDrainSeconds + shutdown.runCancelSeconds)
  + shutdown.gracefulCloseTimeoutSeconds
```

plus a few seconds to close the store. Set Kubernetes' `terminationGracePeriodSeconds`, or Docker's `--stop-timeout`, above that. A SIGKILL leaves every run for the next boot, as a crash does.

**Ctrl+C, and stopping it on Windows.** SIGINT (Ctrl+C, on every platform) and SIGBREAK (Ctrl+Break, Windows only) run the same shutdown as SIGTERM, logged as `========== SIGINT RECEIVED ==========` (or `SIGBREAK`), and once it has finished the process ends by the interrupt itself, so a shell, wrapper or service manager reads it as before: on macOS and Linux it dies of SIGINT (a shell reports 130), and on Windows it exits with `130` (`149` for Ctrl+Break). A second Ctrl+C half a second or more after the first ends it at once the same way: the store is not closed, and the next boot records the runs still in flight as interrupted. One that comes within half a second of the first is taken for the same keypress, because a terminal sends Ctrl+C to every process in its foreground group and `npm run`, `npx` and `bun run` each forward it to the server as well, so one keypress reaches the server two or three times. Under `npm start` and `npx`, the prompt returns at once while the server finishes its shutdown behind it.

On Windows, SIGTERM cannot be caught: `kill`, `taskkill /F`, `Stop-Process` and Node's `child.kill()` with any signal end the process at once, as SIGKILL does, and the next boot records the runs. To stop a server gracefully there, press Ctrl+C or Ctrl+Break in its console, or have the service manager send a console Ctrl+C. NSSM's default stop does, but waits only 1.5 seconds for it before ending the process, so raise that above the shutdown's length: `nssm set <service> AppStopMethodConsole 30000`. A Docker container stops with SIGTERM, which a Linux container handles as above.

**Stored builds on Snowflake.** A stored build on a Snowflake connection runs on the connector's one session pool, which queries share, so Publisher does not set `ABORT_DETACHED_QUERY` on it (an extract's Snowflake read runs on a build session of its own, which does set it). With Snowflake's default, `FALSE`, a build statement whose Publisher process died runs on, and bills, to its timeout. Set it on the user Publisher connects as, once:

```sql
ALTER USER <publisher user> SET ABORT_DETACHED_QUERY = TRUE;
```

Snowflake then aborts a statement whose client has gone away. It is harmless for queries, which a client that is gone no longer waits for either.

## A catalog on Postgres

With `store.backend=postgres` (`PUBLISHER_STORE_BACKEND`) and `store.postgresUrl` (`PUBLISHER_STORE_POSTGRES_URL`) set to a
`postgres://` URL, the store's records live in that
database instead of `publisher.db`: environments, connections, storage destinations, packages, versions, runs and
the theme, in the connecting role's default schema, with their own `schema_migrations` ledger. Nothing is written to
both. What is rebuilt from the models stays local: the search index in `publisher.db.derived`, and the chat model's
doc parts and questions in `publisher.db`. Package files stay under `publisher_data/`, so a server on a Postgres catalog still keeps its root.

- **A schema of its own** is required: the catalog's tables have common names (`packages`, `connections`,
  `schema_migrations`), and Publisher treats a table by such a name in its schema as its own. A boot refuses a
  `schema_migrations` only when it has no `checksum` column; another tool's ledger that has one is read as
  Publisher's.
- **The role** needs to create tables in its default schema. At each boot the shape check also creates and drops a
  scratch schema (`publisher_shape_<pid>_<time>`) to build the declared shape in.
- **TLS is set in the URL,** as libpq's `sslmode` (`postgres://…/db?sslmode=verify-full`). A URL without one
  connects without TLS, so set it for any database the server does not reach over a private network.
- **One process per store,** as with the file, and enforced the same way: before it opens anything else,
  `publisher.db` included, a server takes the store's lock (a Postgres advisory lock keyed on the schema, on a session
  held for the server's life). A second server, on another root or the same one, finds it held and waits, not ready,
  logging `store_locked` once, and opens the store when the first stops, so a rolling update's new pod takes over from
  the old one. Every write runs on the session that holds the lock. If that session drops (a database failover or
  restart), the server logs `store_lock_lost`, is not ready, and takes the lock back before it writes again. If another
  server took it first, that server owns the store: once this one can reach the database, it logs an error that starts
  `Another Publisher process took this Postgres store`, stops its materialization runs, refuses every write with a
  `503`, and stays not ready until it is restarted; liveness stays `200`, so restart it when you see that line. Connect
  to Postgres directly, not through a connection pooler.
- **Switching `store.backend` switches the state of record.** Package files stay under `publisher_data/` for both
  backends. The store a boot opens is the state of record: its environments, packages and versions are what the
  server serves, and startup removes a version folder that store does not name, so the other backend's version folders
  under the root are cleaned up. To start the store you switch to from the config, boot once with
  `--initialize-storage`. A URL set alone switches nothing: under the default `store.backend=duckdb` it is ignored,
  with a `store_postgres_url_ignored` warning at boot. Moving an existing `publisher.db` into Postgres is not
  supported yet.
- **Readiness follows the database.** A boot that cannot reach Postgres waits, not ready and alive, retrying with
  backoff until it answers; a refused password or a store too new fails the boot as before. While serving, a lost
  connection fails readiness (`503`, `reason: POSTGRES_STORE_UNREACHABLE`) until the database answers again and the store's lock is back, seen within
  a few seconds by a `SELECT 1` ping; liveness stays `200`. `publisher_store_reachable` and
  `publisher_store_unreachable_total`, labelled `backend`, count the database's outages, not a lost lock (configuration.md). A statement waits at most 30 seconds for the
  server's answer, so a connection that stops carrying traffic without closing is dropped and counted as an outage
  rather than holding the catalog. `store.onUnusable=recreate` never sets local files aside over a refusal from the
  Postgres catalog: that boot fails, naming the catalog.
- **`--initialize-storage`** drops the tables Publisher declares, and its ledger, from the schema, by name: another
  application's table under one of those names (`packages`, say) is dropped too, so give the store a schema of its
  own. Tables under other names are left alone.
- **Backups** of the records are the database's own (a dump or snapshot of that schema). `publisher.db` then holds
  only what the models rebuild.

## Secrets at rest

With `store.secretsKey` set, the store holds every secret encrypted: the passwords, tokens, keys,
service-account JSON and every other value of a connection, storage destination or sync under a secret's
name. A write encrypts what it stores, and each start encrypts what the store still holds as plaintext.
Without a key secrets are stored as plaintext, and each start warns `store_secrets_plaintext`.

`store.secretsKey` (`PUBLISHER_STORE_SECRETS_KEY`, or a whole `${VAR}` reference in
`publisher.config.json`) is 32 random bytes, as 64 hex digits or base64 (`openssl rand -base64 32`).
It is a key, not a passphrase: nothing slows down a guess, and the key's id, which is in every
encrypted value, lets one be checked. Startup refuses a key that is a repeated byte or short pattern,
but it cannot recognize a passphrase, so generate the key.
Keep the key outside the server root and its backups.

**If a secret cannot be encrypted**, the start fails: the server prints `PUBLISHER_INIT_FAILED` with
`PUBLISHER_STORE_SECRETS_NOT_SEALED` and the code of the cause, and is not ready. The store is sound, so
`store.onUnusable: recreate` does not set it aside. What was encrypted stays encrypted, and nothing is lost.
Find the cause by its code, mend it, and start again: that start encrypts the rest. From Postgres the code is a
SQLSTATE, such as `53100` for a full disk. From `publisher.db` it can be only `Error`: look first at the free
space and the permissions of the server root. A Postgres store that cannot be reached is no such failure: the
start waits for it.

**Encrypting does not reach old copies.** The live store itself, `publisher.db` or the Postgres database, can
still hold the old plaintext in space it has freed and not yet reused. So can backups, stores under
`.unusable/`, and a Postgres store's write-ahead log, its archives and its replicas. After the first start
with a key, make new credentials, send them, and revoke
the old ones. Then delete those backups and `.unusable/`.

**Rolling back** goes to 0.31.3 or later, with the same key set: that release reads what this one
encrypted, and stores as plaintext what is written while it runs. The next start of this release encrypts
it. An older release refuses the store ([migrations.md](migrations.md#rolling-back-a-release)) and leaves it
unchanged: start 0.31.3 or this release on it. Do not use `--initialize-storage`, although the older release's
message offers it: it discards what was created through the API. Only with the store in `publisher.db` and
`store.onUnusable: recreate` do 0.30.x and 0.29.x set the store aside instead, and start with an empty one.

Each encrypted value is a versioned envelope that names its key by an id derived from the key
(`$pubsec$v1$<key id>$…`), so the key id appears in the store and in errors and the key never does.
AES-256-GCM binds it to where it is stored: the table, the row's id and the field's full path. A
value copied to another row or field, by someone who can write the store but not read the key, does
not decrypt, and a row made to name another row's secret is not read: like one no key opens, only its
own entry fails, until its secret is sent again. A rename keeps a row's id, so it changes nothing.

- **Turning encryption off.** Set the key as `store.secretsKeyPrevious` and unset `store.secretsKey`.
  The next start writes every value that key opens back as plaintext, and logs how many; after it, no
  key is needed.
- **Rotating the key.** Set the new key as `store.secretsKey` and the old one as
  `store.secretsKeyPrevious`. The next start encrypts every value again under the new key, and logs how
  many. Once a start has logged no entry it could not decrypt, unset `store.secretsKeyPrevious`. Keep a copy
  of the old key for as long as you keep a backup, or a store set aside under `.unusable/`, from before
  that start.
- **A wrong or missing key.** A value no configured key opens is never read as text. Only its
  connection or storage destination fails: each package that uses the connection reports a
  `loadErrors` entry naming the connection, the field and `store.secretsKey`, never the value, and
  the rest of its environment serves. A build, drop, listing or load on such a destination is refused
  the same way, before anything is sent to its catalog. A sync whose secret no key opens reads as
  having none; a write that sends it no new secret, for the same source, keeps the stored one. The
  start warns `store_entry_not_settled` for each such connection and destination, logs one error naming
  every secret it could not open, and leaves them encrypted until their key is set. Set the key it was encrypted with, or write the secret again.
  An update to an entry with secrets that cannot be read must send a new value for each of them, or
  `null` for one it no longer needs, such as the password when it changes to a connection string.
  One that leaves any out answers 400 naming the fields it must send, and changes nothing, so the
  only copy of a secret is never lost by accident. Deleting the connection still deletes its secrets.
- **A value that only looks encrypted.** Any value that starts with `$pubsec$`, in any field, is
  read as an envelope: one that is damaged, or of a format this release does not read, is refused the
  same way, never sent as a credential, and a write that sends one answers 400. A real credential
  cannot start with `$pubsec$`.
- **A field a later release encrypts.** This release decrypts an envelope under any field name, so
  it reads a field a later release adds to the encrypted set. Once decrypted, such a field is treated
  as this release treats it: if it is not a secret field here, it appears in plaintext where this
  release shows that field.

### One copy of each entry

A connection's or storage destination's row has a `settings` column, which holds the entry without its
secrets, and names its secret in the `secrets` table. It also has a `config` column, where releases before
0.32.0 wrote the whole entry a second time. The two copies differ if 0.26.1 or earlier, which knows only
`config`, changed the entry after a rollback. At each start, after the migrations, the server keeps one
copy of each entry, whole, and sets `config` to `{}`. It never joins a setting of one copy with a secret of
the other. The first row that fits applies:

| What the row holds                                                                                 | Used                                                                       | Start warning                 |
| -------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- | ----------------------------- |
| `settings` opens, and `config` is `{}` or the same entry                                           | `settings`                                                                 | none                          |
| `settings` opens, and `config` differs and has every secret field that the entry in `settings` has | `config`                                                                   | `store_entry_copies_differed` |
| `settings` opens, and `config` differs and lacks one of those fields, or does not open             | `settings`                                                                 | `store_entry_copies_differed` |
| no entry in `settings`; `config` opens and is not `{}`                                             | `config`                                                                   | none                          |
| the secret of `settings` is gone; `config` opens and has every secret field that `settings` names  | `config`                                                                   | `store_entry_copies_differed` |
| the secret of `settings` is there, and no configured key opens it                                  | neither: the row stays as it is, and a start with the right key settles it | `store_entry_not_settled`     |
| anything else, such as no entry in `settings` and a `config` of `{}`                               | neither: the row stays as it is, and no key mends it                       | `store_entry_not_settled`     |

A field that is `null` or empty holds no secret. Both warnings name the environment and the entry, and never
a value.

- **`store_entry_copies_differed`** says which copy is used. Compare what the API answers with what you
  expect. If it is wrong, send the entry again with its secrets. A password that 0.26.1 or earlier cleared is
  still in `settings`, so it is kept: send the entry again to clear it.
- **`store_entry_not_settled`** names an entry that fails alone: what uses it is refused with
  `CONNECTION_SECRET_UNREADABLE`, and the rest of its environment serves. Its `config` can still hold a secret
  as plaintext although a key is set, and the warning then says so. Set the key the entry was encrypted with
  and start again, or send the entry again with every secret, which sets its `config` to `{}`. That removes
  what the row still held, and the server logs a warning that names the entry.

### What is not a secret field

Encryption covers the values the store keeps under a secret's name
(`password`, `token`, `privateKey`, `serviceAccountKeyJson`, `secretAccessKey`, `sasUrl`,
`connectionString`, and the rest). A credential written into another field is stored as written: a
`setupSQL` statement that carries one inline, or a URL with a user and password or a signed query
string in a field such as `connectionUri`, `fileUrl` or `bucketUrl`. Use the secret fields for
credentials.

## What a backup must include

Stop the server, then copy, as one set:

- `publisher.db` and `publisher.db.wal`, from the [store's directory](#the-stores-directory) when
  `store.directory` is set. `publisher.db.derived` is not needed: the server makes it again. A backup
  of the whole directory holds it, and with it values read from your databases;
- `publisher_data/`, excluding `.staging/` and the DuckDB spill directory (they are swept on the
  next start, so copying them only copies garbage). `.install-records/`, `.restoring/`, `.retired/`
  (an entry can be the only tree of a package whose delete failed, which the next start puts back),
  every version folder and every `<connection>.duckdb` with its `.wal` are in it;
- `publisher.config.json`;
- with `store.secretsKey` set, the key, kept apart from the backup: without it the backup's secrets
  cannot be read ([secrets at rest](#secrets-at-rest));
- for a DuckLake destination: its catalog database and its data bucket, which live outside the root.
- with `store.backend=postgres`: a dump of the store's Postgres schema, taken while the server is stopped. Its records
  name the version folders under `publisher_data/`, so restore the dump and the root together: a root
  restored beside an older dump has folders no record names, and startup removes them.

Restore to the **same absolute path**: the catalog records absolute paths, so a root restored
elsewhere points at folders that are not there.

Before restoring into a root, check `.unusable/in-progress.json`, in the store's directory. It is there only when a boot under
`store.onUnusable: recreate` stopped partway through setting a store aside, and the next boot finishes
that move whatever the setting is now. The journal names the files that failed, and a boot moves only those:
when it finds another `publisher.db` there, such as one just restored, it moves nothing, fails startup and
names the journal. Put back what the interrupted move left in `.unusable/<time>/` and
`publisher_data/.unusable/<time>/` or discard it, then delete the journal. A journal written by 0.32 or
older names no file, and its move is finished over whatever is there, so with one of those delete the journal
before restoring.

Only `publisher.db` and its `.wal` are recognized this way. Package folders put back alone, with no
`publisher.db`, are not: the boot tries to finish the move over them (#3557). So delete the journal before
restoring anything into a root that has one.

A backup of a running server is not a point-in-time copy: the database file and its log are written
independently, and a version folder placed after the database was copied has no row in the copy. The
restart removes such a folder, so the restored root is consistent, but it does not contain what was
published after the copy of the database. When the copy holds more such folders than one crashed
first publish leaves, the restart is refused instead (`store_rows_missing`,
[above](#the-recovery-contract)): take the backup again with the server stopped, or move those
folders aside.
