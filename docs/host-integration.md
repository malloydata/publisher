<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Host integration

This page is for a **host**: a control plane, a router or an orchestrator that places packages on
several Publisher workers, routes requests to them and polls their `/status`. It lists what such a
host may rely on, how it should read a worker's answers, and what it must not do. Publisher runs
behind the host's gateway and does not authenticate anyone itself
([security-posture.md](security-posture.md#operating-model-a-microservice-behind-your-gateway)).

The rules come down to four habits:

1. Parse leniently. Ignore fields you do not know, and treat an unknown value as "not serving for
   new work", never as a reason to tear anything down.
2. Decide by HTTP status first, then refine by `reason`.
3. Treat an absence as unknown, not as gone, and confirm before you act on it.
4. Never answer a shared-resource refusal by spreading the work wider.

## `/status`: what a host may rely on

`GET /api/v0/status` is the heartbeat. A poll reads an in-memory snapshot: it takes no package lock,
reads nothing from the database and never starts a load. Packages that are still loading for the
first time are listed only with `?includeLoading=true`.

**Stable fields.** From 0.23 to 0.25, every `200` carries the top-level fields below, and every
entry carries `name`, `resource` and `status`. The other entry fields are present where the table
says. A first-time load listed under `?includeLoading=true` carries only `name` and `status` until
the load finishes:

| Field                                                                                   | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| --------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `timestamp`, `initialized`, `version`                                                   | When the status was read, whether startup finished, and the server's release                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `bootId` (from 0.27)                                                                    | One UUID per process start. A different value on a later poll means the worker restarted, even on the same host and pid: treat what it held in memory as gone, and read its versions again                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `operationalState`                                                                      | `initializing`, `serving`, `draining` or `throttled` (memory back-pressure). Act on nothing until `serving`. `draining` and `throttled` mean: send no new work here                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `environments[].packages[]`                                                             | One entry per package, and for a versioned package one entry per version this worker holds                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| entry `name`, `resource`                                                                | Which package the entry describes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| entry `versionId`, `latestVersion`, `loaded`, `saved`, `archived`                       | On a version's entry only (absent on an unversioned package's): the version, the package's `latest` (`null` while it has none), whether this server takes queries for the version, and whether it is archived. `loaded` says nothing of what is in memory. `saved` (from 0.31) says whether its compiled models are all on this server's disk. A `loaded: false` version that is not archived is still held, and `notLoadedReason` says why it does not answer. A version still being published, listed under `?includeLoading=true`, has no `archived` yet                                                                                                                                                            |
| entry `status.serving`, `status.loading`                                                | Whether this server takes queries for it, and whether a load is running. `loading` is per package today: while one version of a package loads, every version of it reports `loading: true`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| entry `manifestBindingStatus`, `boundManifestUri`, `boundManifestDigest`                | Present only on a loaded copy. `bound` plus a digest equal to the sha256 of the bytes you wrote confirms a bind                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `inputFindings[]` `load-table-entry-missing`, `load-table-entry-declined` (from 0.27.1) | A stored table the version's build plan holds and the manifest you bound binds no table for: its source answers by its `freshness.fallback` (live, or refused under `refuse`). The host-only `manifestEntry` names the source and its `sourceEntityId`. `missing`: the manifest has no entry for it, and the finding clears once a manifest you bind holds one this server binds. `declined`: the manifest holds one and this server declined it, for `manifestEntry.declineReason` (`no_table_name`, `unusable_name`, `storage_destination`, `refused`, `address_moved`, `connection_mismatch`, `connection_unresolved`, `unquotable_name`, `build_plan_unavailable`); sending the same entry again does not clear it |

**Optional fields.** These are present only when non-empty, and absent means "none":
`loadErrors`, `unrecoverable`, `connections`, `inputFindings`, `degraded`, `emptyReason`,
`initError` and `duckdbMemoryOvercommit` at the top level, and `appliedGeneration` on a version
entry. `resourceUsage` (from 0.29) is absent only until the first sample, about 5 s after start.

**Resource usage.** `resourceUsage` reports the process's memory and CPU, for placing work on the
worker with the most headroom. The server samples them every 5 s on its own timer and stores the
block, so a poll does no extra work:

- `memory.currentBytes` is the process's RSS, the memory the memory governor throttles on, DuckDB's
  included. `limitBytes` is the tightest cgroup memory limit on the process, else the host's memory
  (`limitSource` `cgroup` or `host`). `highWaterBytes`, present only while back-pressure can start
  (`memory.maxBytes` set and `memory.backpressureEnabled` not false), is where back-pressure starts: stop placing work above it, and without it,
  near `limitBytes`. The cgroup's own count of memory (page cache, tmpfs) can be higher than RSS.
- `cpu.limitCores` is the cgroup CPU quota, unrounded (`2.5`), when it binds below the host's CPUs,
  else the host's CPUs. Use is in cores (CPU seconds per second, every thread included), so the share
  is `avgCores / limitCores`.
- `memory.windows` and `cpu.windows` hold one entry each for the last 60, 600 and 3600 seconds:
  `avgBytes`/`peakBytes` or `avgCores`/`peakCores`. A peak is the largest 5 s sample.
  `coveredSeconds` is the time actually sampled, less than `seconds` until the process has run that
  long, and the average is over it alone. A new `bootId` means the windows started again.

**The reduced body.** On a server with [a bearer token set](security-posture.md#bearer-token-authentication),
a poll that sends no credential is not refused: it gets `200` with only `operationalState` and
`redacted: true`. Check for `redacted` before you read an absent environment as missing, and send the
token to get the whole body. A token that does not match gets `401`.

**Parse leniently.** New fields appear in minor releases. `loadErrors[].sources` was removed in 0.25.
The schema marks only `name` as required, so a generated client enforces nothing else. In practice:

- Ignore fields you do not know.
- Read a missing optional field as absent, not as an error.
- Treat an unknown `operationalState` or `manifestBindingStatus` value as "not serving for new work".
  Do not tear anything down over it.

**A `/status` entry carries only what a reconcile reads.** 0.27.0 removed
`PUBLISHER_PACKAGE_INLINE_FIELDS`, which made each entry the whole package response; set, it is
ignored with a startup warning.

**Judge a worker's health over several polls.** `/status` shares the event loop with work that runs
on the main thread, so one poll can be slow under load. Use a generous timeout (10 s or more).
Declare a worker dead only after several failed polls, and only when `/health/liveness` fails too.

## A version missing from `/status` is unknown, not gone

A worker can leave out a version it still holds:

- If its first read of the version rows fails at boot, it reports `serving` but lists only the
  versions loaded in memory until a later read succeeds.
- An entry that throws while it is being described is left out of the poll rather than failing it.

So treat a version missing from `/status` as **unknown**. Before you re-dispatch it, reclaim its
tables or delete it, confirm with the per-package call:

```
GET /api/v0/environments/{env}/packages/{pkg}/status?versionId={version}
```

That call never loads anything. It answers `404` for a package this environment does not know, and
for a named version the package does not hold: a `404` confirms that version is absent, not
necessarily the package. A
5xx or a timeout from it means the version is still unknown: try again later, and never act on it
as gone.

## Errors: decide by status, then by `reason`

`reason` is a plain string with no enum. New reasons can ship in any release, and some responses
carry none. `MANIFEST_UNAVAILABLE` alone appears on 400, 422, 500 and 503. The rule for any error:

1. **Decide by the HTTP status first.** An unknown or missing `reason` gets the generic handling for
   its status.
2. **Retry on another replica only** for a 503 whose `reason` names a condition of that replica
   alone: `ADMISSION_REFUSED`, `UNAVAILABLE` (a part of that server not ready or failed, such as
   its package-load worker pool), `SERVER_DRAINING`, `CONNECTION_REPLACING`,
   `CONNECTION_UNRECOVERABLE`, `STORE_UNRECOVERABLE`, `DUCKDB_STREAM_STALLED`, or
   `QUERY_RESOURCES_EXHAUSTED` with `cause: memory`. Honour `Retry-After` when it is sent, rather than a fixed wait. `Retry-After`
   alone is not a cue to move: it says when to try again, not where.
3. **Do not retry on another replica:**
   - a 503 whose `reason` you do not know or that is absent, with or without `Retry-After`: back off
     and retry the same target;
   - a 503 for a condition every replica shares, even one that carries `Retry-After`:
     `DATABASE_BUSY` and `CONNECTION_POOL_EXHAUSTED` with `pool.cause: breaker` (the shared
     database refused a login), `MANIFEST_UNAVAILABLE` (the host's manifest store) and
     `BUILD_PLAN_REFRESHING`. Another replica meets the same wall, and moving the request spreads
     the load. Backing off and retrying the same target is fine. `CONNECTION_POOL_EXHAUSTED` with
     any other `pool.cause` (`queue_full`, `cap`) is this worker's own session cap: one retry on
     another replica, after its `Retry-After`, is fine, but do not re-place the package (below). With
     no `pool`, or a `pool.cause` you do not know, back off and retry the same target;
   - `QUERY_RESOURCES_EXHAUSTED` with `cause: spill_refused`, which fails the same way everywhere;
   - any 4xx (`SOURCE_REFUSED` has one exception, below).
4. **Never retry a 504 on your own.** A 504 is a timeout. The work may have completed, and a raw
   write that answered 504 may have been applied.
5. **Never eject a worker because of a request's error status.** A worker's health comes only from
   `/health/liveness`, from `operationalState`, and from whether `/status` answers at all, judged
   over several polls. A worker that is shutting down answers `503` after its drain window; on
   0.25 that body carries no `reason`, and from 0.26 it carries `reason: SERVER_DRAINING`. Both are
   expected.

`409 SOURCE_REFUSED` is answered the same way on every replica, so it is not retried, with one
exception. A reader of an extract that answered `load-table-unbuilt` with an `extract` object in the
body is retried once on another replica, which may hold a newer generation
([inputs.md](inputs.md#5-serving-and-refusal), "The 409").

## The input contract of a version

From 0.31.0 a server compiles a version against its _input contract_: the written record of the
tables and columns that the version reads. Every server of a version should check against the same
one, so the host keeps it. [Inputs](inputs.md#2-contracts) has the whole rule; in short:

1. **Read it once.** After the publish, `GET …/versions/{versionId}/contract` answers `contractFile`,
   the text to store byte for byte, and `contractHash`, the sha256 of its bytes. A 404 with
   `missingInputs` means that the contract is not whole yet, not that the version is down. From
   0.33.0 the answer to the publish itself has that list when the publish could not read some inputs.
2. **Name it on every placement, bind and reload:** `contractLocation`, where the file is, and
   `contractHash`. The location must be under the environment's package storage or one of the
   server's [`contractLocationRoots`](configuration.md). A signed `https://` link always needs the
   hash. A server that already has the file of that hash reads nothing.
3. **Set `inputs.policy` to `host`** on each server. A break against a contract that the host named
   then refuses the sources that read the input. A break against one that the server captured itself
   is only reported, except for a source with an access rule. Under every value, what reads a table
   name that an edit of a connection sent to another table is refused
   ([inputs.md](inputs.md#when-a-connection-no-longer-fits-a-version)). `require` also refuses every query on a
   version whose contract the host has not named; use it only once the host names them all.
   While a return to 0.30.x is possible, set it with the variable `PUBLISHER_INPUTS_POLICY`, which
   0.30.x ignores; it does not start with the setting in the file or on the command line.

| Answer                              | What to do                                                                                                                                                          |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 424 `CONTRACT_UNREADABLE`           | `detail.reason` says why: `not_found`, `hash_mismatch` or `format_unsupported`. Correct the location, the hash or the file. The same request fails on every server. |
| 424 `CONTRACT_LOCATION_NOT_ALLOWED` | The server's roots do not cover the location. Change the location or the setting.                                                                                   |
| 424 `CONTRACT_REQUIRED`             | Only under `require`. Ask one other server of the version, once, then name the contract.                                                                            |
| 503 `CONTRACT_UNAVAILABLE`          | Send the request again after its `Retry-After`.                                                                                                                     |

## What a host must not do

- **Do not re-place a package elsewhere** in response to `ADMISSION_REFUSED`,
  `CONNECTION_POOL_EXHAUSTED` or an open session breaker (`/status` `connections[].sessions.breaker`,
  or a 503 whose `pool.cause` is `breaker`).
  - `ADMISSION_REFUSED` caused by that package's own memory just moves the pressure to the next
    worker.
  - Each worker opens its own pools for each connection to a database (`query`, `build`, and the
    catalog connection's `query`: 10 sessions by default), so more replicas of a package push the
    database's role closer to its connection limit. A login refused for that reason opens that
    connection's breaker on every worker.
  - Size connections × workers × pool sizes below the role's limit
    ([connections.md](connections.md#sizing-database-sessions)).
- **Do not retry a package load on another replica after `503 ADMISSION_REFUSED` on 0.25.0 or
  earlier.** On those releases a publish, dry run or reload that ran out of time answered this, with
  `Retry-After: 5`. Treat it as a load timeout: retry later on the same target, with jitter. Rule 2
  still holds for other `ADMISSION_REFUSED` answers, such as a query refused under memory pressure.
- **Do not auto-retry a `504 PACKAGE_LOAD_TIMEOUT`** (from 0.25.1, a patch that carries this
  breaking change). It means a load waited out its deadline, often behind another package's slow load in the
  same queue. Back off, and if it repeats for one package, raise that package's timeout or isolate
  it. Do not read it as "this version is broken": do not re-publish the version or re-place it.
- **Do not retry `load-table-expired` on another replica.** Every replica computes the same expiry
  instant from the same binding ([inputs.md](inputs.md#4-the-binding-check), "On the clock").
  Rebuild the table instead.
- **Do not answer `bind_failed` by re-placing the version elsewhere.** The other worker reads the
  same bucket. Re-send the manifest instead (below).
- **Do not let two workers write one stored table at once.** Each worker excludes its own runs (one
  active run per version or package, a 409 `MATERIALIZATION_CONFLICT` otherwise), but no worker sees
  another's. When you move a package to another worker, a run create you sent to the old one can time
  out at your end yet have been accepted there, and then two workers build the same physical name.
  - For work that is not a delta, give each placement a fresh generation, so the new worker writes
    names the old one does not.
  - After a create whose outcome you do not know, adopt or stop the run the 409 names
    (`details.activeMaterializationId`, from 0.26.1) rather than starting another.
  - When you give up on a worker you cannot reach, defer dropping the tables it was building until
    you know its runs have stopped.
  - From 0.29.0, send a fence ([below](#the-fence-an-epoch-per-placement)), so a worker you have
    replaced cannot overwrite what the new one wrote.
- **Do not retry in lockstep** on `Retry-After`. Add your own jitter. From 0.26 an
  `ADMISSION_REFUSED` answer's `Retry-After` is already drawn from 5 to 10 s; jitter anyway.

## The fence: an epoch per placement

From 0.29.0 a host that moves packages between workers can send an epoch with each run,
`buildInstructions.fence`: an integer of 1 or more that you raise each time you place the package on
another worker. It is opt-in: a run without one has no epoch to check. A server that does not know
the field ignores it.

- **Where it is checked.**
  - At create: an epoch older than one a run of the package that this server still records carried
    is refused with **422 `FENCE_STALE`**. That status is permanent, not a 409: do not retry the same epoch.
  - At an extract's generation claim, inside its DuckLake transaction, against the epochs the
    address's commits carry.
  - At an in-place write on Postgres or DuckDB, inside the write's transaction, against the epoch the
    `publisher_fences` table in the table's schema records for it. An in-place write is an incremental
    delta, or the swap of a full refresh onto the table's name.
  - A stored table's instruction whose `generation` is older than the build its table already holds is
    refused too, from 0.32.0 with or without a fence. The build is read once, before this one starts, so
    of two builds that run at once the older can still finish last: only a fence covers that, on Postgres
    and DuckDB.
  - A write refused this way fails its source with `code: fence_stale`. Nothing is written, and the
    source is not `retryable`.
  - An equal epoch is the same owner, and passes.
- **What is not checked.** A stored table on BigQuery, Snowflake or any other warehouse has no epoch
  check at its write: it relies on a fresh generation per placement, as before. The generation check
  above still applies there. A run without a fence has no epoch check, even over a table a fenced
  run wrote. Send the fence on every run of a fenced package.
- **The echo.** A fenced run carries its epoch in `metadata.fence`. Before you commit a run's
  manifest or advance a ledger from it, check the echo against your current epoch, and refuse a run
  whose echo is older.
- **Telling a server reads it.** The echo is the signal: a run created with a fence whose record
  has no `metadata.fence` was built by a server that ignored the field (one older than 0.29.0, or one
  rolled back to one). Treat such a run as unfenced. `GET /api/v0/status` `version` tells you the
  same thing up front.
- **Epochs only rise.** The create check compares against the newest epoch carried by the runs of
  the package that the server still records, with no expiry. Deleting runs (a run delete, a package
  delete, or a re-publish that clears a version's runs) can lower that newest epoch, so the create
  check is an early answer, not the guard; the write-time checks are, and they do not read run
  records. A host that resets its counter is refused with 422 on that worker until it sends an epoch
  above the old ones.
- **`fence_stale` from an older generation.** An instruction whose `generation` is older than the
  build its table holds fails `fence_stale`, with no fence or with the newest epoch: number
  generations upward across placements. A host that restores its counter raises it above the
  generation the failure's `reason` names.
- **The `publisher_fences` table** holds one row per fenced table, `(table_name, fence)`. It is
  Publisher's, and costs one row per table. A fenced run needs permission to create it in the
  written table's schema, and it shows when that schema's tables are listed. Dropping it forgets the
  epochs, so the next fenced write records its own. On DuckDB the table has no key, so two workers'
  very first fenced writes to one table can both pass. Every later write is checked.

## When the host is absent

Nothing in Publisher needs the host to stay alive: there is no heartbeat, lease or callback. A
worker serves what it has bound until a time-based expiry, and then several things happen at once:

- **Tables expire at their bound on every replica at once.** A stored table or an extract
  generation expires when its age passes its own bound: its `freshness.max`, or twice its window
  when no max is declared. Tables of one age with different bounds expire at different instants, so
  plan an outage against each table's bound, not one instant for all. A table with neither a window
  nor a `freshness.max` never expires. Age is measured from the `dataAsOf` the host bound, on the worker's own clock. A table
  a run built from its source carries that run's `dataAsOf`, and one built over another stored
  table carries that table's age, so whole families of tables share one instant. A host that stops
  building for longer than the bound meets every affected package expiring on every replica at
  once.
  - Extracts and `freshness.fallback="refuse"` sources then answer `409 SOURCE_REFUSED`
    (`load-table-expired`).
  - `live` sources answer from the warehouse, provided their upstream is bound. One whose upstream
    is refused is refused too.
- **Live fallbacks then hit the warehouse together.** Live answers are slower and heavier. They
  hold the per-worker query slots (32 by default, refused without a queue) for longer.
- **The per-database session pool is shared** for the databases the session broker manages
  (Postgres and SQL Server). It is shared by every environment and tenant on a worker, keyed by
  the database's host, port and name. One package's live fallback can leave a
  tenant whose own tables are fresh with `503 CONNECTION_POOL_EXHAUSTED`.
- **Recovery needs the host.** It comes when a new build binds.
- **Before you take the host down,** rebuild, or make sure each table's bound covers its age at
  shutdown plus the outage you plan for: a table already one hour old under a two-hour
  `freshness.max` expires one hour into the outage.

## Bindings, generations and restarts

- **`appliedGeneration` is kept in memory only.** It is set per version entry: the generation of
  the binding record a worker has applied to that version. A restart loses it, so the field is absent until the host pushes
  again, and 0.24.x never reports it. A host that waits for a replica to report the generation it
  sent must re-send the record after the replica restarts, or it never routes to that replica.
- **A manifest bind with body `{}` clears the binding.** So does a `null` `manifestLocation`. A
  host-owned version then serves live: extracts and `refuse` sources are refused, and the rest
  answer from the warehouse. Always send the `manifestLocation` you mean to bind.
- **After a worker restarts, check for `bind_failed` and re-send the manifest.**
  - A restart, a lazy load or a reload fetches each version's manifest again, with a 15 s
    deadline. The same deadline bounds every manifest read: a bind, a drop's or a reclaim's read of
    the registered manifests, a build's seed. An object-store read (`gs://`, `s3://`) is cancelled
    at the deadline. A local-file read on a hung mount cannot be cancelled: it is abandoned at the
    deadline and its caller (and a drop's or reclaim's read slot) moves on, but one thread of the
    server's I/O pool stays held until the operating system returns the read.
  - On 0.25, a fetch that fails or times out leaves the version on `manifestBindingStatus:
bind_failed`, serving live. It is retried in the background only for a transient database
    error, so an object-store blip at restart time sticks until the host acts.
  - From 0.26, a fetch that times out, meets an object store's 408, 429 or 5xx, or a network
    failure is also retried in the background, with backoff, for up to 5 minutes. A host-owned
    version whose lazy load or reload cannot fetch a manifest location this worker bound before
    binds the manifest it last bound there and reports its `boundManifestDigest`, then fetches
    again until it binds. A restart has no last-bound manifest, and a bind you send never falls
    back, so the check below still holds.
  - From 0.31, a version whose manifest location holds no file answers live until a later try finds
    one, and is then bound by itself. So it is after a reload that names a contract alone. Meanwhile
    a source declared `freshness.fallback="refuse"` answers 503 `PACKAGE_MANIFEST_UNAVAILABLE`,
    never live. A `PUT …/manifest` that names a location with no file is refused, as before.
  - Poll `/status` after every restart. For each loaded version on `bind_failed`, `PUT` the manifest
    again (`PUT …/versions/{v}/manifest` with its `manifestLocation`). Then confirm by `bound` and
    `boundManifestDigest`.
- **A manifest entry for a `refuse` table with a window or a `freshness.max` needs a `dataAsOf`.**
  Without one, the table is expired at once. A `refuse` table with neither has no bound, never
  expires, and its `dataAsOf` decides nothing.
