<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Deployment

> What this is: how to run a built Publisher server — via `npx`, Docker, or Docker Compose — and how
> to read its lifecycle state. For the full config/env-var reference, see
> [configuration.md](configuration.md). To build from a clone, see [development.md](development.md).

> **Operating model.** Publisher is a microservice. Run it locally with your own permissions,
> bound to loopback, or inside your existing cloud as a service reached only through the gateway
> or application that authenticates your users. It does not authenticate anyone, and its access
> controls rely on that gateway setting the givens from a verified identity. Never expose `:4000`
> or `:4040` to untrusted callers. See [the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway) for what the gateway has to do.

## Run with npx

```bash
npx @malloy-publisher/server --port 4000
```

Open http://localhost:4000 to explore the bundled example packages. `storefront`,
`governed-analytics`, and `html-data-app` are cloned from GitHub on first launch — expect a short wait
before `operationalState` reports `serving`. No credentials required.

`npx` runs Publisher on your Node, which must be Node.js 24 or newer. On an older one the server
prints `PUBLISHER_UNSUPPORTED_NODE required=>=24 detected=<version>` and exits before binding a port
([startup signals](configuration.md#startup-signals)). The Docker image runs Publisher under Bun, so
the Node floor does not apply to it.

Run one first launch at a time: two `npx` first runs installing concurrently can race in the shared
npx cache and corrupt the install. If the command stops working after an interrupted or doubled-up
first run, delete the cache under `~/.npm/_npx` and run it again.

### A file appears in the directory you run from

On startup the server writes a `.mcp.json` into its **working** directory (not `--root`) so an AI
agent started there connects with no manual setup. It only ever creates, never edits, and it skips
several cases including git working trees and the home directory; see
[configuration.md](configuration.md#the-mcpjson-the-server-writes) for the rules.

For a service rather than a terminal, set `PUBLISHER_MCP_CONFIG_FILE_ENABLED=false`, which is what the Docker image
does: nothing starts an agent session in a service, so the file is pure side effect there. Two things
otherwise bite. The file outlives the process and is never corrected, so a stale one can point an agent
at whatever holds that port now. And a process manager that leaves the working directory unset lands in
`/`, which the server skips on its own.

## Verify it's working

```bash
curl -s http://localhost:4000/api/v0/status | jq .operationalState   # → "serving"
curl -s http://localhost:4000/api/v0/environments | jq '.[].name'    # → list of environments
```

`operationalState` reports the current server lifecycle:

- **`serving`** — ready to handle requests.
- **`initializing`** — loading packages and connections from `publisher.config.json`. Normal on boot,
  and especially noticeable on the first run when sample packages need to be cloned from GitHub. Wait
  for `serving`.
- **`draining`** — graceful shutdown in progress: the server is waiting for in-flight requests to
  finish before closing. Controlled by `PUBLISHER_SHUTDOWN_DRAIN_DURATION_SECONDS` and
  `PUBLISHER_SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS` (see [configuration.md](configuration.md)).
  The last thing shutdown closes before the logger is `publisher.db`, which checkpoints it: the next
  process opens a store with no write-ahead log to replay. Only after a stop that logged `Publisher's own
  database closed` is a root safe to copy as `publisher.db` alone; after any other stop (a
  `store_close_timeout` or `store_close_failed`, a crash, a kill), copy `publisher.db.wal` with it, since
  the log can hold committed writes the file does not. The close waits for a statement in flight, checkpoints, and
  gives up after 10 seconds. It comes after the rest of shutdown, so budget the orchestrator's grace
  period (`terminationGracePeriodSeconds`) at the drain, plus the graceful-close wait, plus 30 seconds:
  up to 10 for the package-load workers to exit, up to 2 for access records still being written, up to
  10 for the store, and the rest for closing the listeners and a margin before the kill. With an OTLP
  collector configured (`OTEL_EXPORTER_OTLP_ENDPOINT`), add its export timeout, which the telemetry
  shutdown waits for. It logs `Publisher's own database closed`,
  or at `warn` `store_close_timeout` or `store_close_failed` and exits anyway. `store_close_failed`
  names the error class as its `cause`: `StoreCloseIncompleteError` when the handle closed but its
  checkpoint failed or could not run (after a fatal DuckDB error), so the log still holds commits the
  file does not. A stop during startup waits for the store to finish opening, within the same 10 seconds,
  and closes it. The next boot then
  replays the log, logs `store_not_closed` at `warn`, and counts it in
  `publisher_store_opens_total{previous_close="unclean"}`, as after a crash or a SIGKILL.
- **`throttled`** — the memory governor has hit its back-pressure limit and is rejecting new package
  loads and queries to stay under `PUBLISHER_MEMORY_MAX_BYTES`. Already-loaded packages remain
  serviceable; the control plane should treat the worker as unhealthy for new load until memory
  drops. While it holds, the governor gives memory back (it flushes DuckDB's allocator, squeezes idle
  unlocked DuckDB instances and, when it lasts a minute, unloads idle non-`latest` package versions),
  so it can clear on its own. Only reported when the memory governor is enabled (see
  [configuration.md](configuration.md#operational-tuning-oom-guards)). A governor that cannot get
  out of it on its own fails readiness, then exits: see
  [a memory governor stuck on native memory](#a-memory-governor-stuck-on-native-memory).

### A memory governor stuck on native memory

The memory governor, on whenever `memory.maxBytes` is set (`PUBLISHER_MEMORY_MAX_BYTES`,
`--memory-max-bytes` or the config file), refuses new queries and package loads with `503` once RSS
crosses its high-water mark, and admits them again below the low-water mark (with
`memory.backpressureEnabled` off it only samples and reports, refuses nothing, and is never stuck).
Refusing work releases
nothing. When the memory above the mark is the JS heap, the collector reclaims it once nothing new
arrives. When it is native memory, DuckDB's buffers and the pages its allocator keeps, nothing
running means nothing frees it, and the pod would answer `503` for good.

The governor counts itself stuck when all of these hold for `memory.stuckReadinessAfterMs`
(`PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS`, default 10 minutes):

- back-pressure is active;
- native memory outweighs the heap. The rule looks at the main thread's heap alone: RSS less that heap
  (`publisher_memory_native_bytes` plus `publisher_load_worker_heap_used_bytes`) is more than that heap
  (`publisher_heap_used_bytes` less `publisher_load_worker_heap_used_bytes`). So the package-load
  workers' heaps count as native here, though `publisher_memory_native_bytes` leaves them out;
- no work is in flight at any sample: a query, until its handler ends the response or settles (even
  after its client went away), a package load, dry run, build-plan
  re-derivation, container check or read, manifest bind, a version's table reclaim, an environment
  being added, an admin table load,
  a materialization run from its create until it settles, or a retrieval index build. A query that
  begins under back-pressure counts once it has run a second: admission refuses queries and loads
  within milliseconds, so traffic a load balancer keeps sending does not hold the pod in the window,
  while a request that proceeds (a compile, a `sqlSource` read) still counts. Readiness never fails,
  and the process never exits, on a sample at which such a request has just begun: the decision
  waits for the next sample;
- RSS has not fallen by 5% or more below where the window began. A smaller fall does not count:
  readiness stays down and the exit wait runs on.

Any sample that breaks one starts the window again, so the waits run from when every condition last
began to hold, not from when back-pressure set in. Work that never settles (a database read that
hangs with no timeout of its own) holds the rule off for as long as it hangs: the pod then keeps
refusing, as it did before this rule, and restarting it is the operator's call. Stuck, it:

1. fails `GET /health/readiness` with `503 {"status":"DOWN","reason":"MEMORY_STUCK"}`, sets
   `publisher_memory_stuck` to `1`, and logs a warning with RSS, heap, native and the open DuckDB
   instances by owner. The orchestrator stops routing to the pod only if it probes readiness: on
   Kubernetes, give the container a `readinessProbe` on `/health/readiness`;
2. if still stuck `memory.stuckExitAfterMs` (`PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS`, default 20
   minutes) later, so with the default waits at least 30 minutes after the conditions first held (the
   sum of the two waits as configured), logs an error with the
   same figures and shuts down as SIGTERM does, minus the drain (access records and telemetry
   flushed, the store closed), exiting with code `1`; a shutdown that hangs is cut off 60 seconds
   past `PUBLISHER_SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS`. Liveness stays `200` throughout: the
   exit is the restart. A SIGTERM shutdown already under way is left to finish, and until the server
   has bound its listeners the exit is not armed: a governor stuck during startup only fails
   readiness.

**Something has to restart it.** Kubernetes does, and so does Docker with a restart policy
(`--restart unless-stopped`). A server started by hand, or under a supervisor that does not restart
it, stays down after the exit: set `memory.stuckExitAfterMs` to `0` there. The flag
`--memory-stuck-exit-after-ms` wins over the variable, which wins over the config file, so set it
wherever the server reads it, and pass no nonzero flag. Both waits run on a monotonic clock, so a
wall-clock step neither shortens nor stretches them.

It clears, and readiness passes again, when back-pressure clears, RSS falls by 5% or more, or work
starts. `memory.stuckExitAfterMs` at `0` keeps a stuck pod running and unready (to take a heap or core
dump, say); `memory.stuckReadinessAfterMs` at `0` turns the rule off. Neither does anything while
`memory.maxBytes` is unset or `0`. A restart is the cure for a symptom: set
`PUBLISHER_DUCKDB_MEMORY_LIMIT` so the DuckDB instances together fit under the governor's ceiling
([performance.md](performance.md#duckdb-memory-the-limit-and-the-process)), and alert on
`publisher_memory_stuck`. `publisher_duckdb_memory_bytes` reports what DuckDB's buffer managers hold,
not everything DuckDB's allocator keeps, and an instance it could not read is counted in
`publisher_duckdb_memory_unread_instances` instead: a low reading there does not clear DuckDB.

### `serving` does not mean everything loaded

A package or environment that fails to load is skipped rather than fatal, so the server still reports
`serving` and simply serves whatever did load. Check `loadErrors` before you treat a `serving` server
as complete:

```bash
curl -s http://localhost:4000/api/v0/status | jq .loadErrors
```

The field is absent when everything loaded. Otherwise it lists what is missing and why:

```json
[
  {
    "environment": "local",
    "package": "sales",
    "message": "Failed to mount local directory: /home/me/my-data/sales-models"
  },
  {
    "environment": "examples",
    "package": "storefront",
    "message": "Package manifest for /publisher_data/examples/storefront does not exist."
  }
]
```

An entry with a `package` names a package that failed to load (a location that would not mount, a
missing `publisher.json`, a compile error) while its sibling packages keep serving. An entry with
no `package` means the environment itself failed to initialize, and its packages are absent with
it. Either way the fix is usually the `location` in `publisher.config.json`, or a missing
`publisher.json` in the package directory.

A probe can ask the same question: `GET /health/readiness?strict=true` answers `503`, naming each
entry's environment and package (the causes stay on `/status`; with
[listener tokens](security-posture.md#bearer-token-authentication) set, only a request with a valid token
gets the names), while anything is in `loadErrors`,
where plain `/health/readiness` stays `200` once the server is ready
([readiness probes](configuration.md#readiness-probes)).

### A load that runs out of time

One deadline bounds each package load, `PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS` (by default twice
`PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS`, 4 minutes), until the package is committed. A request load (a
publish, a dry run, a reload, an MCP `reload_package`) counts from the request's arrival, so the fetch
of the package's location and the waits for the package's lock and for a package-load worker count
against it. A load nobody waits on (a boot load, a watch-mode recompile, a background retry, a
manifest bind's recompile) counts from when a package-load worker takes its job, so a boot whose
packages queue behind one worker loads every one of them however deep the queue. Until a worker takes
its job, such a load's fetch and lock wait are not bounded. A rebind that compiles nothing (a manifest
naming the tables the models already compile over, with other schemas or freshness) takes no worker,
so it counts from its own start. The first load of a published version is the exception: every request and query
needing that version shares it, and it counts from its own start, so restoring its files and its waits
for the files lock and for a worker count against it. A request that runs out of time waiting on it
answers 504 and stops waiting; the shared load keeps its own deadline and, if it finishes, serves later
requests. So is the copy a manifest bind loads beside the one served (a bind naming another contract
location): it counts from its own start, and when it runs out of time the bind answers 504, the copy
served keeps serving, and the version's manifest and contract location are put back.
Either way it covers the compile and its schema reads, and the work after it.
Separately, a compile still running at twice `PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS` has its worker
stopped.

At either bound the load is cancelled: the git clone is killed and an S3 request aborted, the worker
job is taken off the queue or its worker terminated, and a cancel is sent to the database for each
Postgres statement it sent. The cancel is an attempt: one that does not reach the database (its
connection fails first) leaves that statement running on its session until it finishes. Nothing is
committed, so a package that was serving keeps serving what it served before, with two exceptions,
each of which the 504's message names. A publish of a version this server already holds with a new
`manifestLocation` records the location before the version loads, and a load that then runs out of
time leaves it recorded. And a published version's first load, with no stored contract, stores the
input contract it captured before it returns, so a deadline that refuses it after that leaves the
contract stored (it is the one the next load would capture).

Some work is not cancelled, and is only no longer waited on, or still waited on:

- **A GCS download** is no longer waited on, but its request runs on until it finishes: the GCS client
  takes no cancel.
- **A `.zip` archive's extraction** (from S3, GCS or a local path) and **a local directory's copy** run
  to the end, and the load answers once they have finished.
- **A published version reclaiming what a deleted predecessor of the same id owed** runs to the end
  before the load answers.
- **A statement on a database other than Postgres** (DuckDB, BigQuery, Snowflake and the rest) is not
  cancelled: it runs to its end on the database. The load still answers promptly, because a schema
  read the worker sent ends with the worker, which is terminated, and a main-thread phase stops being
  waited on at its next phase check, so the answer can overshoot the deadline by that one step.

None of these commits anything (the recorded `manifestLocation` and the stored input contract above
are the two exceptions). Every
load commits just before its copy serves, after its manifest bind: a reload from the location an
unversioned package was installed from whose bind is cancelled, or runs past the deadline, puts the
previous tree back and the previous copy serves on. If putting the tree back fails, which is logged,
the package stops serving until the next start finishes putting it back (from `.restoring/`, see
[local-state.md](local-state.md)). A published version's same-version publish with a new manifest
location is the exception named above: it records the location before it binds. A bind that simply fails (a manifest that cannot be fetched or read) is not
a cancel: the new copy installs and serves live. A request answers `504` with `reason: PACKAGE_LOAD_TIMEOUT`, and its message names the phase
the load was in (`fetching the package`, `waiting for the package lock`, `waiting for a package-load
worker`, `compiling`, and so on) and the setting. A boot or watch load reports the same message in
`loadErrors`, with `codes: ["package-load-timeout"]`. That entry refuses nothing: a reload that only
ran out of time found nothing wrong with the files, so a standalone build of the package still runs
(a build answers 409 only after a reload that refused the files, and a timeout after one keeps that
refusal). A publish, a reload or an MCP `reload_package`
whose client disconnects is cancelled the same way, logged as cancelled and answered nothing. A reload
of a package not loaded yet loads it first as a load of its own: a disconnect during that first load
only stops the request's wait, and the first load runs on. A report write whose reload runs out of
time puts the previous text back and reloads it under a deadline of its own, then answers the same
`504`, so it can hold its client for up to about twice `PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS`.

A package that needs longer, or a database that answers its schema reads slowly, needs a higher
`PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS`; raise `PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS` too when the message
says the compile ran out.

### Recovering from a fatal DuckDB error

A fatal DuckDB error (an `INTERNAL` or `FATAL` error) invalidates one DuckDB instance. Publisher replaces it
in-process:

- The statement that crashed it answers `400` with `reason: CONNECTION_CRASHED_BY_QUERY`. The message names
  DuckDB's error class (`INTERNAL` or `FATAL`) but not its text, which can quote a value; the log line carries the
  class too. Resending it unchanged crashes the instance again, so do not retry it, here or on another replica.
  A connection whose own setup crashed it answers `424` instead ([below](#a-connection-publisher-cannot-recover)).
  A raw SQL statement keeps its generalized `500`.
- Every other statement in flight on that instance is interrupted, so a long query does not hold the
  replacement, and answers a transient `503` (`reason: CONNECTION_REPLACING`, `Retry-After: 5`), which a router
  reruns on another replica.
- The next lookup gets a fresh instance. A lookup on a file whose dead instance is still closing waits up to 45
  seconds for it and usually succeeds; past that wait it answers the same transient `503`.

A sibling request that already holds the connection when its instance dies, a table or SQL-source read, and a
package load answer that `503` too (a load, instead of a compile error), and so does a DuckLake catalog lost from
its locked instance, however Publisher finds it. A load whose own read crashed the instance keeps its compile
error, and a reload refused this way keeps serving the models compiled before it. A crash during a schema read (a
package load, a reload, or `compile_model` at `file` or `package` scope) answers that operation's own load or
compile error with no `reason`; its message, and the `/status` `loadErrors` entry, name only DuckDB's error class
(`INTERNAL Error: this statement crashed its DuckDB instance and its text is withheld; do not resend it unchanged.`) and not DuckDB's own
text. Each such reload reruns the read, so it can crash the instance again.

#### A connection Publisher cannot recover

A dead instance whose native state is unknown cannot be freed safely, so Publisher keeps it (abandons it) for
the life of the process: one whose handle failed to disconnect (or a fresh connection Publisher opened on it to
probe or read it), or whose own close failed.

Every other dead instance is closed and its connection recovers in-process, even with a transaction open: a plain
`duckdb` file reopens with its committed rows, and an instance that attached a catalog (DuckLake, Postgres,
BigQuery, Snowflake, any `ATTACH` in `setupSQL`, or a MotherDuck open) is closed too, its catalog's transaction
rolled back as it disconnects. On DuckDB 1.5, Publisher abandoned every death of an instance that
attached a catalog, because DuckDB 1.5.5 never freed one that died in a statement on a DuckLake and closing one
with a transaction open aborted the process; DuckDB 2.0 fixed both (duckdb/duckdb#26869). An abandoned instance
costs its connection, never the process:

- A file-backed `duckdb` connection whose instance was abandoned is down: its file is never opened twice.
- A file whose dead instance is still draining after two full lookup waits (a call on it ignored the interrupt,
  an extension blocked on the network, say) is down until that instance closes: it is then freed, and the next
  lookup opens the file fresh.
- A connection whose own setup step crashed DuckDB (an `ATTACH` in `attachedDatabases`, a `setupSQL` statement,
  a DuckLake attach, a package sandbox's session setup) is not in this list: its configuration is the fault, so a
  restart usually reruns the crash. It answers `424` with `reason: CONNECTION_SETUP_CRASHED` instead, and is latched under
  that connection's own config so no request builds another instance to crash. Only an
  edit of that connection or a restart clears it, not an unrelated edit. A restart helps only when the cause was outside the
  configuration (a file the setup reads, say): restart Publisher once that is fixed. It is never in `/status` `unrecoverable` and never
  fails the strict probe. A file connection whose `ATTACH` crashed gets its file back
  once the dead instance closes. Only if that instance was abandoned does the file stay refused until a restart, as
  the first item says, and then a lookup of the edited connection that meets that file is listed like any refused file.
- An in-memory connection (`ducklake`, MotherDuck) whose instance was abandoned is replaced on the next lookup,
  while the process holds no more than four abandoned instances. Past that cap, one whose instance dies is held
  down. Editing its config so it opens under new settings makes it a different connection, which opens fresh.

A connection that is down answers `503` with `reason: CONNECTION_UNRECOVERABLE` and no `Retry-After` until the
server restarts or is redeployed (or, for a dead file instance still draining, until the drain ends, or, for an
in-memory connection, until an edit opens it under new settings), so a router reruns its queries on another replica. The server's other
connections keep serving. `GET /api/v0/status` and the MCP `get_status` list each one under `unrecoverable`, by
`environment`, `kind` (`connection`, a storage `destination`, or a `package`, whose private `duckdb` sandbox is
down), `name` and, for a package loaded as a version, its `versionId`, and omit the field when none is down. `?strict=true` reads that same list, so the probe fails
exactly while the list is non-empty. An edit clears an entry only when it opens the connection under a new file or
new settings; the same file stays refused, so an edit does not free a file whose instance was abandoned, and
reverting an edit lists it again. An entry held only because its dead instance was still draining clears when that
instance closes. The entry clears at the connection's
first lookup after the edit, not at the edit itself: until then it stays listed and the strict probe keeps failing.

The cap is process-wide and counts every abandon, a file's included: past it, an in-memory connection whose
instance is abandoned at its death stays down. Past the cap with no connection held down (a late failed close, say),
nothing is listed and no probe fails; `publisher_duckdb_abandoned_instances` shows the leak. The same holds for a
scope nothing live owns (a deleted environment, a connection or destination the config no longer names, a package
version that is no longer loaded until it loads again, a connection test, a build session's work directory, a
connection built outside any scope): it is in neither the list nor the probe, the `duckdb_instance_unrecoverable` log names it,
and the gauge counts its memory.

The cap holds connections down; it does not bound memory. An abandoned instance is never closed, so DuckDB never
frees its buffer pool: each keeps up to its `memory_limit` until a restart. The worst case is the abandoned count times `memory_limit`, on top of the live instances, and the count
keeps rising past the cap. Left unset, `memory_limit` is derived from the memory ceiling (half of it, split across
`duckdb.memoryBudgetInstances`); under `off` it is about 80% of the container's memory for each instance. Alert on any non-zero `publisher_duckdb_abandoned_instances`: each one is
kept until a restart.

Only Publisher's own database takes the whole process down: when `publisher.db` fails to reopen twice, or fails
to close its invalidated instance or a replacement that did not open, its requests answer `503` with
`reason: STORE_UNRECOVERABLE` and `Retry-After: 30`.

#### Which liveness probe

| Probe | Fails on |
| --- | --- |
| `GET /health/liveness` | the store only: `503 {"status":"DOWN","reason":"STORE_UNRECOVERABLE"}`. |
| `GET /health/liveness?strict=true` | the store, and any entry in `/status` `unrecoverable` (the probe reads that list): `503 {"status":"DOWN","reason":"CONNECTION_UNRECOVERABLE"}` (the store's reason when both are). |

A restart brings a down connection back, and costs everything else the server is serving. Where one server is
shared by many tenants or connections, keep the plain probe: a restart costs every tenant, and the router reruns
each `503` from the one connection that is down on another replica. Where a server serves one deployment (Docker,
Compose, one Publisher per customer), use the strict probe, so the orchestrator restarts it:

```yaml
livenessProbe:
  httpGet:
    path: /health/liveness?strict=true
    port: 4000
```

`strict` takes `true` or `false` only; any other value answers `400`, which a probe reads as a failure. A query
that crashes DuckDB the same way every time makes the strict probe restart the server each time it arrives; a connection whose own setup crashes DuckDB does not (`CONNECTION_SETUP_CRASHED` is not listed, since a restart usually reruns it). See
[readiness probes](configuration.md#readiness-probes).

The Docker image's `HEALTHCHECK` and the Compose example use the strict probe, but Docker and Compose only mark
the container unhealthy: plain Docker and `restart: unless-stopped` do not restart it. Kubernetes does, and so
do an autoheal sidecar and Swarm. A local or `npx` server has no orchestrator: once it logs
`duckdb_instance_unrecoverable`, restart it by hand to bring that connection back.

The log codes, each at `error` unless a row says `warn`, name the instance by a number that two lines share when they are one instance,
and never carry a DuckDB message:

| Code | Meaning |
| --- | --- |
| `duckdb_instance_invalidated` | A fatal error invalidated a shared instance (`fatalType`: `INTERNAL` or `FATAL`). |
| `duckdb_instance_abandoned` | An invalidated instance was kept for good, with its `cause`: `failed_disconnect` or `failed_close`. |
| `store_unrecoverable` | Both probes now fail, once: `publisher.db` could not be reopened or closed (`source: store`, `scope: process`). A connection that is down is `duckdb_instance_unrecoverable` instead. |
| `duckdb_instance_unrecoverable` | A connection is down, once per lost instance: its `source` (`abandoned_cap`: past four abandoned instances; `file_instance`: a file's instance was abandoned; `drain_overdue`: a dead file instance still draining after two lookup waits, which its close ends), and the `owner`, `root`, `connection` and `kind` that say which connection to fix. `/status` `unrecoverable` lists it by name when a live environment, destination or package owns it; any other scope appears only here. |
| `duckdb_connection_setup_crashed` | A connection's own setup step (an attached database, its `setupSQL`, a DuckLake attach, a package sandbox's session setup) crashed DuckDB (`fatalType`, and the `owner`, `root`, `connection` and `kind` that say which connection to fix), once per config: it answers `424` `CONNECTION_SETUP_CRASHED` until that connection is edited or the server restarts. Not in `/status` `unrecoverable`; a restart usually reruns it. |
| `ducklake_catalog_unavailable` | A DuckLake catalog is missing from its locked DuckDB instance (`connection`, `origin`, `instance`): the connection reopens once the instance's other holders are released, and a stored read of it answers live meanwhile ([materialization](materialization.md)). |
| `duckdb_fatal_probe` | A fatal error that is not DuckDB's invalidated text is being confirmed with a `SELECT 1` on a fresh connection to the instance (`instance`, `fatalType`). At `warn`. |
| `duckdb_fatal_survived` | The probe found the instance alive, so the statement's error stays its own and nothing is replaced (`instance`, `fatalType`, and `probeErrorCode` when the probe failed). At `warn`. |
| `destination_session_join_killed_instance` | A storage destination session's join statement killed the pool's DuckDB instance, once per destination (`connection`, `instance`, `fatalType`); no session of that destination joins again. |
| `duckdb_parser_invalidated` | The SQL parser's DuckDB instance was invalidated by a fatal error (`fatalType`) and is being reset. At `warn`. |
| `duckdb_store_invalidated` | The `publisher.db` instance was invalidated by a fatal error (`fatalType`) and is being replaced. |
| `duckdb_store_reopen_failed` | The replacement `publisher.db` instance did not open (`errorCode`); the next statement tries once more, and a second failure fails liveness (`store`). A cleanup that failed while reopening is not retried: the store is already unrecoverable. |

## Process roles

`role` (`PUBLISHER_ROLE`, `--role`, or `role` in the config) says what one process is, so a deployment can split
the work across processes with different reach:

- `serve` (the default) runs the main API, MCP and the Console.
- `build` is a build host that serves no query. It runs the main API, but answers only the host-driven routes
  listed under [Process roles](configuration.md#process-roles) and refuses every other with `403`
  `ROLE_NOT_SERVING`. It mounts neither MCP nor the Console, so give it no MCP port to expose: a
  `PUBLISHER_MCP_PORT` that is set is not bound, and the startup log says so. Set `adminApiEnabled: false` on a build
  process, which withholds the admin API. A build process never holds the admin API's catalog credential: it
  refuses to start with `PUBLISHER_ADMIN_CATALOG_DATABASE` set, whatever the admin port or `adminApiEnabled`. It still
  holds the database writer role the environment push hands it, which its builds commit with.
- `admin` runs only the admin API, for the process that holds the catalog credential
  ([ducklake.md](ducklake.md), "Running it on its own").

`servingApiEnabled` is deprecated. `servingApiEnabled: false`, as a file key, `PUBLISHER_SERVING_API_ENABLED` or
`--no-serving-api-enabled`, is read as `role: admin` with a warning: replace it with `role: admin`. A `true` only
warns; delete it. Given beside a `role` it disagrees with (`false` with `serve` or `build`, or `true` with
`admin`), it fails startup, naming both. Keep `servingApiEnabled: false` (or `PUBLISHER_SERVING_API_ENABLED=false`) beside `role: admin` until no rollback target predates 0.26.3, or roll an admin process back only to an image that reads `role`: an older image ignores `role` and defaults `servingApiEnabled` to true, so it would start the main API and MCP beside the admin listener while holding the catalog credential. Set together, the two start as admin with one deprecation warning.

## Checking packages in CI

To fail a pull request that breaks a model, run the server in [check mode](configuration.md#check-mode-for-ci):
it loads and compiles every package the config names, prints each error with its file, line and
column, and exits `1` if anything failed to load (`2` if it could not check at all), without binding
a port or writing to the server root. This workflow checks a repository that holds its
`publisher.config.json` and packages at the root, with DuckDB-backed (or credential-free)
connections:

```yaml
# .github/workflows/malloy-check.yml
name: Malloy check
on: [pull_request]
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with:
          node-version: 24
      - name: Load and compile every package
        run: npx --yes @malloy-publisher/server@latest --check --config ./publisher.config.json
```

- Run it from the repository root, as above: on GitHub Actions each problem is also printed as an
  `::error` workflow command naming its file relative to the working directory, which is how the
  annotation lands on the file in the pull request.
- Each run reads the config and the package files as they are in the checkout; nothing carries over
  between runs.
- A connection that needs credentials reads them the way the server does, from the variables the
  config's `${VAR}` references name, so pass them as `env:` from the repository's secrets.
- Add `--check-fail-on-warnings` to fail on package warnings as well, such as a render tag the
  renderer cannot apply.
- Pin a version (`@malloy-publisher/server@0.x.y`) instead of `@latest` for a check that does not move
  under you.
- To check a running deployment instead, as a post-deploy smoke test, poll
  `GET /health/readiness?strict=true` until it answers `200`, and fail on `503`.

## Docker

Two ways to run Publisher in Docker: build the image from source, or pull the pre-built image from
Docker Hub. Either way, the container's `WORKDIR` is `/publisher` (mount your `publisher.config.json`
there), REST is on `:4000`, and MCP is on `:4040`.

Without that mount the server still starts and reports `operationalState: serving`, with no
environments and an empty catalog. That is a supported way to run, since environments can be created
over the API afterwards, so it is not treated as an error. Three places say so: a line
naming the path that was checked,

```
Serving with no environments: no publisher.config.json was found at /publisher/publisher.config.json
when the server started. Create one there (in Docker, mount it at that path) and restart, or pass
--config <path>. Environments can also be created at runtime through the API.
```

and the machine-readable readiness line on stderr, whose counts carry what `serving` alone does not:

```
PUBLISHER_READY url=http://localhost:4000 mcp=http://localhost:4040 environments=0 packages=0 load_errors=0
```

The third is `GET /api/v0/status` (and the `get_status` MCP tool), which carries the first line's
text as `emptyReason` for as long as no environment exists.

If you expected packages and see `environments=0`, the config did not reach `/publisher`.

The server runs as uid 1000, not root, so a volume or bind mount it writes to must be writable by
that uid. A new named volume is. One that an earlier image, which ran as root, wrote to needs a
one-time chown; [`packages/server/README.docker.md`](../packages/server/README.docker.md#the-server-runs-as-a-non-root-user)
has the command.

### Build from source

```bash
docker build -t malloy-publisher .
docker run -d \
  -p 4000:4000 -p 4040:4040 \
  -v $(pwd)/publisher.config.json:/publisher/publisher.config.json:ro \
  malloy-publisher
```

If you don't have a config yet, copy
[`packages/server/publisher.config.example.duckdb.json`](../packages/server/publisher.config.example.duckdb.json)
as a starting point — it loads the three DuckDB example packages the server ships with, plus
`clinical-records`, from GitHub (no credentials needed).

### Pre-built image

The official pre-built image is published to Docker Hub at
[`ms2data/malloy-publisher`](https://hub.docker.com/r/ms2data/malloy-publisher).

```bash
docker pull ms2data/malloy-publisher
docker run -d \
  -p 4000:4000 -p 4040:4040 \
  -v $(pwd)/publisher.config.json:/publisher/publisher.config.json:ro \
  ms2data/malloy-publisher
```

**Tags:**

- `:X.Y.Z`: pinned to a specific release; recommended for production.
- `:0.N`: the newest release of a line, which never crosses into a breaking release (while
  Publisher is pre-1.0, a new `0.N` is a breaking release).
- `:latest`: the newest release.
- `:canary`, and an exact `0.N.M-canary.<time>.g<hash>` per build: `main` as it stands, built on demand by a maintainer
  (`gh workflow run release.yml -f task=canary`), the same version as the npm `canary`. For trying a change before it is released, not for production.

[RELEASING.md](../RELEASING.md) describes the channels and when each moves. Images are signed; its
Permissions section shows how to verify one. The old `*-dev` tags (e.g. `:0.0.198-dev`) are frozen at
0.0.198-dev6 (May 2026); they still resolve, so an existing deployment pinned to one keeps working,
but don't use them for new deployments.

### The dlt child image

The Dockerfile's `dlt` target builds the `-dlt` image. CI builds, scans and smoke-tests it from source on a change, and scans it weekly. No
release publishes it, since no run of a sync starts a child through it yet; to try it, build it (`docker build --target dlt .`). It is not Publisher: the plain image stays the parent, and the `-dlt`
image is the child an [ingest](ingest-design.md) runs in. It holds Python, the pinned `dlt` and `pyarrow` and the
dependencies of the [`dlt-sync` skill](../skills/dlt-sync/SKILL.md)'s `dlt_sync.py` (a hashed lock in a read-only virtual
environment, so nothing installs at run time), and that script with its built-in sources (`sources/`, `dlt_sync_support.py`, `dlt_sync_credentials.py`)
and the lock at `/opt/dlt/requirements.lock.txt`. The build runs `dlt_sync.py manifest`, so a built-in that does not load
fails the build. The image sets no `ENV`.

Its `CMD` is `/usr/local/bin/publisher-dlt-supervisor`, which listens on the abstract socket `@publisher-dlt-child` and runs
one child per connection for a relay in another container (`dist/dlt_relay.mjs` in the plain image, set as `dlt.command`).
The relay sends the secrets' variables and the request; the supervisor starts the child with them, answers with the child's
stdout, and closes the socket only after it has killed and reaped everything it started. It serves one connection at a time, and
one child runs at a time per Publisher process (a gate in `runChild`, which holds until the child's last event is handled and its staging
is emptied), so a relay is never queued behind a running child and no child reaches another sync's staged objects. The relay's exit code
is for operators (0 when the supervisor closed after taking the request, 1 otherwise); Publisher reads the run's last `finished`
event, and a child that ends without one fails its own run as `ingest-child-lost`, which is retryable: a relay that finds no
supervisor ends so.

**What the pod template gives the child container.**
- The `-dlt` container starts before the `publisher` container: a native sidecar (an init container with `restartPolicy: Always`)
  with a startup probe that passes once the supervisor listens, so the first run finds it. Init containers run in the order
  listed, so list the one that prepares the work directory (below) before it.
- A shared network namespace (one pod), which is all the socket needs.
- Two variables, `DLT_SOCKET_NAME` (`@publisher-dlt-child`) and `DLT_PARENT_UID` (1000, the `publisher` container's). The
  supervisor exits at start if either is missing or malformed, and keeps both out of the child's environment.
- A read-only root filesystem and an emptyDir at `/tmp`. Nothing writes into the image at run time.
- `/dev/termination-log` is a channel the child can write and the pod's status shows. The supervisor truncates it at start and after every run, so it carries nothing from one run to the next, and never writes content there.
- `seccompProfile: RuntimeDefault`: unconfined, a uid's kernel keyring would outlive a run, and a child could add a key to it.
- `dlt.workDir`'s `staging`, mounted at the same path as in the `publisher` container. The template prepares it: Publisher
  refuses a `staging` that its group cannot write, that others can, or that is not sticky, and an `emptyDir` is made 0777 (2777
  with an `fsGroup`), so an init container running as root makes it `chown 1000:2000` and `chmod 3770`. The same container
  prepares the work directory itself (owned by uid 1000, mode 755: Publisher refuses one its group or others can write) and
  `host/` (owned by uid 1000, mode 700). The child writes
  `staging.dir` there, with its own files in `dlt/` and its staged objects in `out/`, which Publisher makes; Publisher copies each staged file from `out/` into `host/` on its own mount, because the child's files belong to another uid. `host/` and the rest of the
  work directory belong to the parent alone and are not mounted in the child container. The child's group is 2000, and
  the `publisher` container's user must also be in group 2000, so it can read and remove what the child stages.
- `PUBLISHER_DLT_WORK_DIR` set outside `publisher_data`, where it is by default: `staging` is
  mounted into the child container, so it must not sit in Publisher's own data volume, where `--init` also fails with `EBUSY`
  on the mount as it deletes `publisher_data`; and what a dead supervisor leaves in it goes only with a volume that is removed
  with the pod (below).
- The image carries `iptables` for the pod's init container, which runs it from this image to limit egress per user.
- No proxy or CA settings: the relay forwards only the secrets' variables, and the supervisor gives the child a fixed
  `PATH` and `LANG`, so `HTTPS_PROXY`, `SSL_CERT_FILE` or `REQUESTS_CA_BUNDLE` set on either container does not reach it. The
  child needs a direct route to its source. (A child `dlt.command` starts without the relay does get Publisher's.)

**What the supervisor does.** It binds the name before any child exists and exits if it cannot, and serves only a peer whose
`SO_PEERCRED` uid is `DLT_PARENT_UID`. The child runs as the supervisor's own uid, so it cannot take the name or be served,
and the supervisor makes itself undumpable, which keeps the child out of its memory and its descriptors. Each child gets
`no_new_privs`, runs the venv's interpreter directly with `-I`, and has a fresh directory under `/tmp` as its `HOME` and working directory.
If anything this uid owns survives a wipe (a tree of any depth is removed, but an entry that cannot be unlinked stays), the supervisor logs
a code and refuses to start another child until a retry clears it. Separation across runs comes from time: before a child starts, the supervisor removes what its uid owns, and any name inside a directory it owns, in that child's own
staging directory, and leaves another sync's alone; after every run it has killed and reaped everything in the container
(including a `kubectl exec` shell run as the same uid, so debug as another uid), then empties `/tmp`, removes this uid's
`/dev/shm` and `/dev/mqueue` entries and its SysV shared memory, semaphores and message queues, and leaves other uids' entries,
which the parent shares. On a pod stop it kills and reaps the same way and exits 143. It exits 70, which ends the container, if a run lowered any of its resource limits or `accept` keeps failing.

**When PID 1 dies with the child.** An abrupt end of the supervisor (an OOM kill under cgroup v2 kills the container's
whole group) skips its after-run step, so a directory the child made 0700 under its staging `dlt/` or `out/` stays, and
nothing the supervisor does at its restart reaches it. Publisher cannot remove that directory: its cleanup of the run fails,
the killed run keeps its own outcome, and every later run of that Publisher tries the cleanup again first and fails
`ingest-staging-unreadable` while it still cannot (the log says the staging could not be emptied). A restart of Publisher does not help. The recovery is a new pod, so put staging on a volume that is
removed with the pod (an `emptyDir`):

- A deployment that runs one Publisher per run, in a pod that is never restarted in place (a Kubernetes Job with
  `restartPolicy: Never`, say), loses only the run in flight; the next run's pod starts with an empty staging.
- A deployment that keeps a Publisher across runs replaces the pod after a supervisor death. Delete the pod: restarting
  its containers keeps an `emptyDir`.
- Staging on a volume that outlives the pod needs a hand step: open what the child's uid owns in staging from the
  `-dlt` container, which runs as that uid; the next run's cleanup then empties it. Name the work
  directory by its absolute path, and keep `\;`, which opens each directory before `find` reads it:
  `kubectl exec <pod> -c <dlt container> -- find /abs/workdir/staging -mindepth 1 -user 10003 -type d -exec chmod 2770 {} \;`.

**When the child breaks the protocol.** Publisher kills the relay and empties the run's staging at once, while the
supervisor is still clearing `/tmp`, before it opens the run's directories. If the child also left a 0700 directory in
staging, and enough files in `/tmp` to make that take a while, Publisher's clean-up fails, with the same log
line. A child that outlives a cancel's grace can end the same way. The dlt child avoids 0700 directories, so this takes a
source that makes its own. It needs no hand step: each run tries the clean-up again before it starts a child. A run that was
already queued can come too early and is refused, `ingest-staging-unreadable`, which is retryable; one that starts after the supervisor
has opened the directories clears it.

**When `dlt.command` starts the child as Publisher's own user.** No supervisor opens what the child leaves. A directory in
staging that this user cannot list or empty (mode 000 or 0300, or 0555 with something in it) refuses every later run,
`ingest-staging-unreadable`, until someone gives it back its mode with `chmod u+rwx`.

The supervisor must be PID 1, which it needs in order to reap and signal every process in the container, and
refuses to serve otherwise. Do not run the pod with `shareProcessNamespace: true`, and do not add `--init`: either puts
another process at PID 1 and the supervisor exits at start. Outside a container, `dlt.command` runs the child directly: a virtual
environment's `python <skill>/scripts/dlt_sync.py sync`, built once with `uv venv` and `uv pip install --require-hashes --no-deps -r requirements.lock.txt`,
where the lock is `skills/dlt-sync/requirements.lock.txt` in this repository: the served skill leaves it out (`.skillignore`), so take it from a
checkout, or use the `-dlt` image's `/opt/dlt/venv`, which is that install (not `uv run`, whose `uv` stays the child's parent and outlives Publisher).

### Docker Compose

A ready-to-use Compose file lives at
[`docker-compose.example.yml`](../docker-compose.example.yml) — it runs the pre-built image with both
ports mapped, a healthcheck that needs `/health/liveness?strict=true` to answer `200` and `/api/v0/status` to
report `serving` or `throttled`, and a named volume for `publisher_data/` so
first-boot package clones survive restarts. To use it:

1. Copy it into your project: `cp docker-compose.example.yml docker-compose.yml`.
2. Place a `publisher.config.json` next to it (or change the volume mount). No config of your own yet?
   Copy [`packages/server/publisher.config.example.duckdb.json`](../packages/server/publisher.config.example.duckdb.json) —
   DuckDB-only samples, no credentials needed.
3. `docker compose up -d`

For env-var configuration, persistent `publisher_data/` volumes, and advanced options, see
[`packages/server/README.docker.md`](../packages/server/README.docker.md).

### The native worker pool

Every blocking DuckDB call (a statement, a fetch) runs on the runtime's native worker pool, and the
pool is process-wide: storage destinations, package sandboxes, materialization builds and the
metadata store all share it. So it caps how many DuckDB statements the process runs at once. A
statement over a storage destination spends most of its time waiting (catalog round trips,
object-storage reads), so the pool, not the CPU, is usually what limits concurrent dashboard reads.

How the runtime sizes it, and so how Publisher reads it (measured on Bun 1.4.4 under `docker --cpus`
and on macOS):

- **Under Bun** (the Docker image, a clone): `UV_THREADPOOL_SIZE` when it is an integer of at least 2,
  else `GOMAXPROCS` on the same terms, else the CPUs the process may use (the cgroup CPU limit,
  rounded down), with a floor of 2: 4 on a 4-CPU pod. A value below 2 is ignored, not applied.
- **Under Node** (`npx`): `UV_THREADPOOL_SIZE` clamped to 1–1024, else libuv's default of 4,
  whatever the CPUs. Node does not read `GOMAXPROCS`.
- **The Docker image sets `UV_THREADPOOL_SIZE=16`.**

It must be in the process environment **when the server starts**. Bun and libuv read it once, when
the pool is first used, so changing `process.env` afterwards is unreliable. In Kubernetes or
Compose, set it in the container's environment; with `npx`, export it in the shell that runs it.

Both variables are read with the same rule the runtime applies, so the size Publisher logs, reports
as `statement_usage`'s `native_pool` and plans the destination sessions with is the size the runtime
uses. `UV_THREADPOOL_SIZE` is the knob to set: a `GOMAXPROCS` meant for something else also resizes
Bun's pool. The server logs what it detected at boot (`Native worker pool: 16
(UV_THREADPOOL_SIZE=16, GOMAXPROCS=unset, Bun)`).

`PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION`, the sessions each storage destination serves reads on at
once, defaults to half this pool, and the server warns, once its boot load is done, when the sessions
of every destination added up could exceed it ([configuration.md](configuration.md#environment-variables--cli-flags)). A statement
cannot be interrupted on its own session: one its caller abandoned (a timeout) holds that session
until it finishes ([malloydata/malloy#3298](https://github.com/malloydata/malloy/issues/3298)).
