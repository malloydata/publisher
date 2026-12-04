# Materialization developer experience (design)

Status: decided 2026-11-28; choices in [Decisions](#decisions-decided-2026-11-28). The local
journey over direct connections has shipped: the check and the summary (#1934), the stats API
(#2086, #2107, #2125), simulation (#2097, scaffolded on by default in #2121), the dry-run summary
(#2113), `servedFrom` in MCP (#2094), the CLI and `not_rerooted` (#2099), and the skills (#2065). What
works is in [materialization.md](materialization.md#simulated-materialization). What remains is
Credible's side of predicting a host, one simulated-contract gap, and the later items; see
[what remains](#the-authoring-journey-what-remains). One question is open: the database tier on a
DuckLake branch. Phases and dependencies only, no estimates. Examples follow the authoring rule
(#2065): `#(materialize)` for sources, `#@ persist` only for named queries and views, `#(rollup)`,
never `#@ preaggregate`.

Citations: `origin/main` at `8448af8ad`, by symbol where possible. `server/` is
`packages/server/src/`, `mat/` is `server/service/materialization/`, `cli/` is `packages/cli/src/`.

---

## The direction

**Local materialization dev ex means validating, not materializing.** Before publishing to Credible,
an author learns locally whether each materialization is **valid**, **will build**, **will serve**
the queries they care about, and is **worth it**. No table is written, and since copying service
data down, even a sample, is a security and compliance problem, every new read here returns metadata
or aggregates, never rows, beyond the live queries the author already runs.

**One local Publisher, one workflow:** the watch-mode server authors already run for modeling and data
apps (`npx @malloy-publisher/server` or a scaffold's `npm start`), with the agent on MCP.
Materialization adds steps to existing skills, not a separate server, API or track. An OSS author's
direct connections make the plan real, with the author's credentials. A Credible author's
`type: "publisher"` proxy connections (from Credible's dev command) make it a prediction of the host,
through the [connection stats API](#the-connection-stats-api).

| Step                                                              | Answers                       | Mechanism                                                        |
| ----------------------------------------------------------------- | ----------------------------- | ---------------------------------------------------------------- |
| [1. Valid](#step-1-valid)                                         | Does it load and plan?        | `--check` (#1934) and one per-source summary                     |
| [2. Simulated materialization](#step-2-simulated-materialization) | Will it build? Will it serve? | Plan, simulate the build, bind and serve through the real router |
| [3. Worth it](#step-3-worth-it)                                   | Is it worth building?         | An `estimating` skill reference over existing tools              |
| [4. Skills](#step-4-skills-land-with-2065-in-2039s-shape)         | How does an agent drive it?   | Skill content shipping with #2065, in #2039's shape              |

Kyle builds the simulation mode and the estimating reference. The ladder: local simulation (no data),
then a [draft on a DuckLake branch](#next-rung-a-draft-on-a-branch-future) (real tables, isolated),
then publish as a merge. An earlier design that wrote tables locally is withdrawn.

---

## Step 1: Valid

**Finish #1934** as drafted: `--check` loads every configured package from a fresh temporary root with
no listener, prints findings and exits 0, 1 or 2; `GET /health/readiness?strict=true` is added.

**One per-source summary.** A source's fate is spread today over the plan's refusals, the serve
verdicts (`mat/serve_verdicts.ts`) and the dry run's `servePath` (`withCutoverPaths`, same file). One
pure function, `materializationSummary(pkg)`, joins them into a row per `#(materialize)` source,
`#@ persist` view or query, and `#(rollup)`:

| Field                 | Values                                                        |
| --------------------- | ------------------------------------------------------------- |
| `name`, `destination` |                                                               |
| `tier`                | `database`, `storage`                                         |
| `mode`                | see [step 2.3](#3-bind-and-serve-through-the-real-router)     |
| `state`               | `built`, `awaiting_build`, `refused`, `failed`, in every mode |
| `serves`              | `serves`, `live`, or `not_judged` for a refused item          |
| `reason`, `fix`       | from the verdict                                              |
| `facts`               | what a simulation [fills in](#5-gaps-and-how-each-is-filled)  |

It feeds four surfaces:

- **`--check`**, a line per item. An invalid annotation already fails the load; a valid but unbuildable
  item warns, and `--check-fail-on-warnings` fails CI on it.
- **`compile_model` at scope `package`**, as `materialization`, before a save (today: refusals and
  unbuilt items only, `server/mcp/tools/compile_tool.ts`).
- **`reload_package`** (today it has only `warnings`, `server/mcp/tools/reload_package_tool.ts`).
- **`get_status`**, as counts.

**One seam with #1577** (`--compile-package`): one "load, report, exit" entry in `server.ts`
(temporary root, config pin, exit codes, signals), which #1934 lands first and owns.

---

## The connection stats API

Only the build reads warehouse metadata today: the collation readers (`COLLATION_READERS` and
`bigquery_build.ts` in `mat/serve/collation/`), the contract capture
(`mat/run/column_contract_capture.ts`) and `nativeTypeCatalogRead` (`mat/run/warehouse_sql.ts`). That
code moves behind the connection resource, for the build, simulation and estimating alike.

**Two read-only GETs** on the connection resource: an option on the existing table route, and one new route:

| Operation       | Route                                                             | Returns                                                                                                                                       |
| --------------- | ----------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| Column metadata | `GET …/connections/{c}/schemas/{s}/tables/{t}?include=collations` | each column's `nativeType`, `collation` and `storedAsDouble`; the table's `defaultCollation` (or `collationUnsupported`), `method` and `asOf` |
| Table stats     | `GET …/connections/{c}/schemas/{s}/tables/{t}/stats`              | row count, bytes, last modified (partitioning and clustering come later)                                                                      |

**Envelope:** `method` (`catalog`, `counted`, `sampled`, `history`, `host`), `asOf`, and a band where
the number is approximate (Postgres `reltuples`, not BigQuery's exact count). An operation a connection
cannot answer returns `unsupported` with a reason, so there is no capabilities call. Collation is read
only for DuckDB, Postgres and BigQuery (`COLLATION_READERS`), so Snowflake, MySQL, Trino and the rest
answer `unsupported` for it. Neither response can hold a row, unlike `run-sql`, which is recorded as
`ungated`.

`storedAsDouble` is set, and true, only on a DuckLake 128-bit integer column, whose data files hold it as a DOUBLE; the stored-type rules and the column contract read it from here.

**Stats on DuckLake** are read from catalog metadata, never `count(*)`: the live data files' record counts minus their delete counts, plus inlined rows minus inlined deletes (`method: "catalog"`, #2107). Where deletes cannot be fully accounted for, the count is an estimate carrying a `rowCountBand`; a catalog failure answers `unsupported`. The route holds a query slot. Plain DuckDB and MotherDuck still count the table.

**Who answers:** a direct connection, from Publisher's per-warehouse code. A proxy forwards both to
Credible, which implements only these, with the host's credentials (whose account can see a different
default collation), possibly from cached or fleet statistics (`method: "host"`), so simulation's
inputs equal the host's.

**Reaching it.** The local Publisher calls the operations in-process; the agent gets column metadata
and table stats (column metadata via `include=collations`) from `search_database_schema` with `tableName`. Through a proxy the routes must exist
on **v0**: db-publisher requires a v0 `connectionUri` (`/api/v0/projects/{p}/connections/{c}`) and
appends suffixes verbatim, so today's proxy lands on v0 paths. The v0 route is required unless the
proxy is changed to re-root onto `/api/v1`.

**Left out, and the stand-in:** cardinality at a grain (`approx_count_distinct` via `execute_query`);
cost basis (the skill asks the author); query history ([`compare`](#later-out-of-scope));
capabilities (`unsupported`); a SQL cost estimate ([Later](#later-out-of-scope)).

### The host's DuckLake, as a metadata-only proxy

Credible's dev command writes one more `type: "publisher"` proxy, to the host's managed DuckLake
destination connection (`connectionUri: …/connections/<lake>`), and sets
`PUBLISHER_ALLOW_PROXY_CONNECTIONS=true` (`allow.proxyConnections`). The two GETs on it return the
host's existing tables, their columns and row counts.

- **Its type.** A proxy resolves only the remote `dialectName` (`server/service/dialects/publisher.ts`),
  and a dialect does not tell DuckDB from DuckLake. The remote connection type comes from
  `getConnection`'s `connectionData`, which `server/service/connection_type.ts` records for **every**
  proxy, source or destination ([step 2.1](#1-load-and-plan-predicting-the-host)). DuckLake compares
  bytes, so collation gets its destination side with no new operation.
- **Declared only as a destination.** The proxy goes inside `storageDestinations`, never in
  `connections`, so no model can name it (`lake.table(...)`), as the gated-sources rule requires
  (today in `materialize.gatedSources`'s note in `server/settings/registry/storage.ts`, a setting,
  default false, that the settings cleanup will hardcode off until its security review): never
  configure a destination's catalog as a connection
  models can name. In simulation only, a destination entry of type `publisher` is accepted
  when its name matches the destination `storage=` names. That means adding `publisher` to
  `DECLARABLE_STORAGE_DESTINATION_TYPES` (`server/service/connection_config.ts`) under simulation, and
  **every** lookup of a destination by name must skip such an entry. The skip goes where the lookups
  start: `Environment.getStorageDestination` and `getStorageDestinationMalloyConfig`, and the
  `destinations.find` calls in `server/service/environment.ts` (around lines 999, 1036 and 1046), which
  feed the attach paths in `server/service/connection.ts`, `mat/run/materialization_build_session.ts`
  and the destination table routes in `server/controller/storage_destination.controller.ts`. It is
  read for type and existing tables, never written, and never queried ([step 2.7](#7-the-guard)).
- **Requirement on Credible (Signed off):** the lake connection is **metadata-only**. Its per-connection
  allowlist is what `PublisherConnection.create` and table listing need: `getConnection`, `/schemas`,
  `/schemas/{s}/tables`, `getTable` (including `include=collations`) and `stats`. It refuses `postQuerydata`
  (`sqlQuery`), `postSqlsource`, `postTemporarytable` and v1 `:run-sql`. Stored tables carry no gates
  of their own (the governor applies `#(authorize)` and `#(access_filter)` at serve time), so a raw
  SELECT against the lake would bypass the gates and pull service data down.
  - **`getConnection` returns `type` and `attributes`** (`dialectName`, `isPool`, `canPersist`,
    `canStream`), which db-publisher's `PublisherConnection.create` reads, and no config or secrets:
    no bucket URL, catalog host or `metadataSchema`, all of which Publisher's own public view of a
    DuckLake includes (`DUCKLAKE` in `server/service/connection_public_view.ts`).
  - **The connection test is the global route.** `PublisherConnection.create` calls `test()`, which
    posts the whole `connectionData` to `POST /api/v0/connections/test`
    (`testConnectionConfiguration`), not a per-connection route. Credible's test endpoint must accept
    the lake's redacted shape.

---

## Step 2: Simulated materialization

Simulation is the real serving code over placeholder tables, so it cannot drift and every surface
shows it. #1611 (Kyle's parked what-if) proved the core against real builds; its `routeWithoutRunning`
and Malloy-typed bindings move into this mode, and it closes.

### 1. Load and plan, predicting the host

Only a proxy connection plans differently. Before the source side shipped, a `storage=` source on
one failed the first eligibility check (`assertStorageBuildReadsConnection`, `mat/plan/materialization_eligibility.ts`)
with `storage_source_unsupported`, so the later checks (parameters, givens, merge keys, gates, the
served copy) never ran and every reason the host would refuse was hidden. A published version, or a
server not simulating, still does.

Under simulation it is planned as the host would plan it: from the remote connection **type**, which
`connection_type.ts` records for every proxy from `getConnection`, never from the dialect, and from the
[lake proxy](#the-hosts-ducklake-as-a-metadata-only-proxy) its destination names. Planning depends on
the type, not the dialect: `storageBuildReadsConnectionType`
(`mat/domain/source_connection_type.ts`) admits `ducklake`, and `assertStorageBuildReadsConnection`
refuses author SQL only for `ducklake`, so a DuckLake source and a DuckDB one plan differently behind
the same dialect. With no lake proxy,
or none matching the destination `storage=` names, the verdicts that need the destination are
`not_knowable_locally` and the rest is still predicted.

**Shipped (source side).** When its caller asks it to plan proxies as the host, the plan records each
proxy's remote type in `connectionTypes` in place of `publisher`, and lists it in `proxiedConnections`
for the messages. The caller is the package load pool, for every load that plans (publish, reload,
package-scope compile, a connection edit's re-derivation): under simulation, for an unversioned
package, decided on the main thread and sent to the load worker, since `plan/` reads no setting. A proxy's simulated stats go through its stats forward
(`method: "host"`), except a bare table name on a host other than DuckLake, which the host would
qualify by a schema this side does not know, so its catalog is read through the proxy. A destination `storage=` names that this server does not declare is reported in a
`destination` fact, and the table's queries are answered live. A destination declared as a lake
proxy routes instead: the host declares only DuckLake, so the served copy compiles against the
DuckLake dialect, and the query is reported served from the table with live rows. Reading the
host's existing tables through the proxy is still to come.

**Same-catalog and managed verdicts** (`sameCatalogTablesReadable`, `managedTablePathRefusal`,
`isSameCatalog`, `managedConnections`) compare connection configs this server cannot see, so they are
`not_knowable_locally` unless Credible forwards them.

**Host settings: nothing is forwarded.** Of the four settings that change a plan, three are removed,
so a local server plans as every hosted cell does: `persist.storageMode` (storage serving is always
on, as every hosted cell runs it), `persist.collisionEnforcementEnabled` (collisions are always
enforced) and `materialize.gatedSources` (today a setting, default false, which the cleanup will
hardcode off until its security review). The fourth,
`persist.addressIncludesDestination`, is kept for now, and simulation uses its local value. Hosted
cells pin it `false`; a local server with it on computes a different address for every `storage=`
source than the host does, so its predicted addresses, physical names and reuse predictions are
wrong. The settings cleanup is a prerequisite ([Phasing](#phasing-and-critical-path)): with
`persist.storageMode` at today's local default (`off`), every `storage=` source would be skipped and
served live.

### 2. Simulate the build

The build runs up to execution and emits every artifact but the data:

- the build SQL (`buildSQLOf`, the string the CTAS in `mat/run/database_build_strategy.ts` wraps);
- the address and physical name;
- the column schema, from **one type source**: the real stored-type rules (`mat/stored_column_types.ts`,
  `mat/domain/live_float4.ts`, `mat/domain/lossless_widening.ts`), not `previewStorageBindings`'s
  `PREVIEW_STORED_TYPES` (which maps number to DOUBLE, drops non-scalar columns, skips rollups and
  covers the storage tier only). Simulation adds rollup bindings and database-tier bindings (new code
  beside `deriveDatabaseServeBindings`);
- the column contract, from column metadata through the contract writer (`compareFrom` in
  `mat/domain/column_contract.ts`, from #2077);
- the manifest entry `ManifestCommitter` would commit, with `mode: "simulated"`, real address and real
  name (the dry run's `preview_` name never reaches an entry), and `builtAt` set to the simulated
  build's time.

**What "will it build?" cannot settle locally.** Build SQL is compiled and planned, never run, so it is
`unvalidated` until a real build, and a warehouse-side failure (permission, dialect gap, statement
limit) first shows in a draft or publish. So do Publisher's own run-time refusals: key checks are
[predicted](#5-gaps-and-how-each-is-filled), DuckDB portability is predicted against the predicted schema
rather than a captured one, and a contract-capture failure is `unvalidated`.

### 3. Bind and serve through the real router

The simulated manifest binds as a real one does (`Binding`, `makeSnapshot`, `pin` in
`mat/domain/binding.ts`). The bind's warehouse readers, `PackageMaterialization.readDatabaseColumns`
and `readStorageColumns` (`mat/package_materialization.ts`), decline a missing table, so the seam goes
there: under simulation they return the predicted types. They are called from the bind, from
`rebindFromCatalog` and from the retry re-reads, so every caller gets the same predicted columns; the
pure `applyObservedColumns` and `holdStorageToContracts` (`mat/serve/bind.ts`) are unchanged.

The served copy re-roots onto never-created placeholder tables declared from the simulated schemas,
as the dry run's `previewServedCopy` (`server/service/model.ts`) does. Queries run
`server/service/model_serving.ts`'s stages (pin, `prepare`, `route` over the simulated bindings,
`govern`, run (`execute`), `report`), so every surface gets the path report, statuses and denials a
materialized server would return.

**Only the simulated manifest binds, server-wide.** In `server/service/environment.ts`, simulation
suppresses these for every package and version, watched or not:

- `bindManifestIfConfigured`, which binds a host manifest at load for any package or version with a
  `manifestLocation`, from its `publisher.json` or from a version row's `manifestPath`;
- `rebindServeBindingsFromLocalStore`, the load-time rebind from the run store (gated today by
  `restoreUnversionedFromLocalStore` for an unversioned package, always on for a version), and
  `bindLocalStoreOrLive` after a manifest is cleared;
- `rebindPackageFromStore`, the rebind after a run or a delete (both refused anyway);
- `settleSharedBindings`, which the `onVersionLoaded` hook runs after a version loads, and which calls
  `rebindVersionFromStore` with `onlyIfMoved` and binds run-store tables.

Otherwise an earlier `local` run's real tables, or a host's, would bind beside the simulated ones.

**One `mode` field**, `simulated | local | draft | published`, on the path report's `servedBy`, each
manifest entry and serve verdict, and each `GET /status` package; all else is identical across modes.
`local` is today's behaviour, kept: a watched package with simulation off, building real tables.
`mode` and `measuredOn` also reach the access record (`server/service/access_record.ts`), the query
metric attributes and the workload log, so a simulated storage hit is never recorded as real.

### 4. Rows come back live

Simulation **never runs the routed stored SQL**. After govern, a query routed to a simulated table goes
straight to `retryLive`, which re-governs on the author's scope: no `reportIncompatible`, no WARN, no
`canDegradeToLive` detour. Running it would hit the guard's proxy refusal, or a real table at the same
content address (from an earlier `local` run, or on a direct connection) and report the wrong
`measuredOn`. `servedFrom` stays the routed answer's, not `live_fallback`, and no failure metric is
recorded. `roundStoredAnswerAsLive` is skipped too, since the answer is live rows. The rows are
correct because served must equal live (R4). In every mode a new field, `path.servedBy.tableSql`,
gives the SQL that reads the table (here, what would have run), and
`measuredOn` says `table` or `live`, so no skill quotes a simulated latency or cost as the table's.

**A known prediction gap: denials.** `retryLive` holds the query to live's ceiling (it clears the
served copy's `answeredBy`), so simulation can deny a query a served copy would answer. The live
answer never bypasses a gate, since gates apply at the entry point, but such a denial is a prediction
the host may not repeat.

### 5. Gaps, and how each is filled

Each fact a missing table would supply carries `basis` (`exact`, `predicted`, `not_knowable_locally`),
`method` and, where approximate, a band. "The destination" is the lake proxy a destination entry
names, else (direct connections) the local `storageDestinations` config.

| Gap                        | Filled from                                                                                                                                                                                                                             | Basis                         |
| -------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------- |
| Stored types               | The destination's type mapping, run statically with the build's rules ([step 2.2](#2-simulate-the-build))                                                                                                                               | `predicted`                   |
| Collation                  | Source side from column metadata (`include=collations`); destination side from the destination (DuckLake binary, database tier the warehouse's own); judged by `mat/domain/collation.ts`                                                | `exact` given the destination |
| Row counts                 | Table stats for base tables; the skill's counts at a grain                                                                                                                                                                              | per method, banded            |
| Key uniqueness             | One aggregate query per key, below                                                                                                                                                                                                      | `predicted`                   |
| Freshness                  | A simulated entry's `builtAt` is its simulated build, so locally it is fresh; whether the host serves it `stale_ok` or live past its window depends on host build times                                                                 | `not_knowable_locally`        |
| Limits                     | Not a connection property (the worker's DuckDB bound and the like) ([Later](#later-out-of-scope))                                                                                                                                       | `not_knowable_locally`        |
| Build time and cost        | Bytes the build reads, from table stats, as an upper bound; calibrating throughput needs the host's build records ([Later](#later-out-of-scope))                                                                                        | `predicted`, wide band        |
| Tables already on the host | Which tables exist, their columns and row counts, from the lake proxy's `getTable` with `include=collations`, and `stats`                                                                                                               | `exact` as of `asOf`          |
| Reuse versus rebuild       | Addresses are content-derived, so a host table at the computed address predicts reuse, its absence a rebuild; a stale contract may still force one, since freshness, contracts and `producer` are unseen ([Later](#later-out-of-scope)) | `predicted`                   |
| Same-catalog, managed      | [Step 2.1](#1-load-and-plan-predicting-the-host)                                                                                                                                                                                        | `not_knowable_locally`        |

**Key-uniqueness verdicts are predicted.** The served copy's pair leaves
(`requireUnique(verdictOf(binding.primaryKeys…))` in `mat/serve/served_copy_serve.ts`) and rollup
variants (`bindingKeyUniqueness` and `storedKeyUniqueness` in `mat/serve/rollup_variants.ts`, with
`binding.ts`'s key checks) read verdicts that only a data-reading build records. A simulated binding
has none, so without a prediction inline `join_many` pairs and key-dependent rollups would come back
not served where a real build would serve them. Simulation predicts each verdict from one aggregate
query per key, `count()` against `count(distinct key)`, and labels it `predicted`:

- **Each check reads its own input**, as the build's does (`pairKeyChecks` and `emitUniquenessCheck`
  in `mat/plan/build_file_generator.ts`): a pair table's level-0 check reads the build copy, with
  given terms and rolling-window bounds left out; a pair level above 0 reads the joined source from
  the file that declares it.
- **The inline `join_one` check is not predicted.** `plannedKeyChecks` predicts rollup, grain-join,
  parent, pair-leaf and stored keys only, so a simulated build of an inlined `join_one` (keyed by one
  column or several) whose joined source repeats its key is predicted to build, where a real build
  fails on it. A real build is the only check of that key today.
- **A null key fails**, as it does in the build: `count()` counts the null row and
  `count(distinct key)` does not, so any null key makes them differ.
- **The binding records both** `primaryKeys` and `primaryKeyColumns`, since `checkedKeyIs`
  (`mat/domain/binding.ts`) matches a verdict on its key column.
- **Only the two counts come back.** The build's check returns the duplicate key values, which are
  rows, so it is not reused; the prediction never returns a key value.
- **Cached by table address**, cleared by `reload_package`, as metadata is, so a save does not rescan.

It is a simulation-internal, cached check, so step 3's "no `count(distinct)` on a first pass", a rule
for the estimating skill's own queries, does not apply to it.

### 6. Watch mode

Simulation runs in watch mode's recompile, only for packages `--watch-env` mounts in place
(`watchEnvironments`, `server/settings/registry/launch.ts`); a published version plans as today, and
the author never publishes locally. A save that compiles re-runs plan, simulated build and rebind; one
that fails keeps the previous simulation and marks the package `stale: true`. A package published
before watch mode needs `--watch-env <env> --init` once (AGENTS.md section 6); a scaffolded
`npm start` is already in watch mode. Only the first watched environment recompiles on a save, so a
second one is simulated at load and on `reload_package` only.

**Metadata freshness.** Metadata is cached in memory by table address, so a save reads only new
tables; as for models, only `reload_package` sees a warehouse schema or permission change, clearing
the cache.

### 7. The guard

Simulation is an authoring mode and **makes no materialization write on any path**: no table,
manifest commit, drop, reclaim, file cleanup or ledger entry, and the build session never opens.
Writes the author makes to their own connection are outside it: `POST …/connections/{c}/temporaryTable`
still works.

**What keeps it off hosted workers** is that it is an explicit opt-in, not a detected environment.
`frozenConfig` rules nothing out: hosted cells run `frozenConfig: false`, since the control plane
registers their packages. `materialize.simulate` is read only from the variable or the flag, never
from the config file; the Docker image never sets it; and only the scaffolded workspace's `npm start`
turns it on. A Credible agent sandbox running watch mode is an authoring server, so if it opts in,
simulation is correct there.

**Setting:** proposed key `materialize.simulate`, so `PUBLISHER_MATERIALIZE_SIMULATE`,
`--materialize-simulate` and `--no-materialize-simulate` (default `false`, on in a scaffolded
`npm start`). It is a variable and flag only, through a new `fileForbidden` property beside `noFlag`
in `server/settings/setting.ts`, rather than widening `kind: "launch"`, so a config file that
travels between servers cannot carry it. Adding it runs `generate-settings-reference`; it is boolean,
so it needs no `SERVER_VALUE_FLAGS` entry.

**At the service and reclaimer seam**, not only the controller, since the scheduler calls
`MaterializationService.createMaterialization` directly (`mat/run/materialization_scheduler.ts`) and
the `Reclaimer` (`mat/run/reclaimer.ts`) drops tables at startup and on delete. Under simulation:

- `createMaterialization`, instructed or not (`POST …/materializations`, the CLI), and
  `deleteMaterialization` and `dropMaterializedTable` answer 409 `SIMULATION_ACTIVE`;
- a storage destination's table routes that write (`dropTable` and `createFileCleanup` in
  `server/controller/storage_destination.controller.ts`) answer 409 `SIMULATION_ACTIVE`;
- all admin catalog API writes (`server/routes/admin.ts`, `server/service/catalog_admin.ts`) answer
  409 `SIMULATION_ACTIVE`;
- a version delete or archive (`DELETE …/versions/{v}`, `PATCH …/versions/{v}` with `archiveStatus`),
  a package delete of a package with versions (`DELETE …/packages/{pkg}`, which calls the
  version-deleted hook for each version it removes), and an environment delete (whose cascade drops
  its packages' rows) answer 409 `SIMULATION_ACTIVE`, since the reclaimer is skipped and its debt
  would be orphaned;
- a runtime watch-mode change (`PUT` and `DELETE /watch-mode` on the admin API, and the deprecated
  `…/watch-mode/start` and `…/watch-mode/stop` on the main API) answers 409 `SIMULATION_ACTIVE`,
  since the watched set is fixed at startup;
- a manifest binding (`PATCH …/packages/{pkg}`, and `PUT …/versions/{v}/manifest`, which exists
  today) answers 409 `SIMULATION_ACTIVE`;
- the scheduler does not start, and the reclaimer is skipped;
- host-manifest binds and run-store rebinds are suppressed server-wide
  ([step 2.3](#3-bind-and-serve-through-the-real-router)).

**Other refusals:**

- Startup with simulation on fails (`PUBLISHER_INIT_FAILED`) with no watched environment, or under
  `frozenConfig`, since a frozen server cannot be authored.
- A package or version whose `manifestLocation` is set (in `publisher.json` or on its version row)
  loads serving live, with a `simulation-manifest-bound` warning; its manifest is never fetched.
- Any query through a proxy declared in `storageDestinations` is refused. The refusal is keyed on that
  declaration site, so a missing or misnamed entry cannot bypass it, and a misconfigured gateway
  cannot leak stored rows past the gates: metadata-only is enforced on both sides.

Builds are refused because a real manifest beside the simulated one would serve a mix of real and
placeholder tables with silently wrong path reports, and write the warehouse. A real local build means
restarting with `--no-materialize-simulate` (`mode: local`).

**Refusal scope: every build on the server.** While simulation is on, every build is refused, not only
builds of watched packages; a server in simulation is an authoring server.

**Failure modes:**

| Case                                                       | Reports                                                                               |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| Warehouse or proxy unreachable                             | facts needing metadata are `not_knowable_locally`, with the cause; a reload retries   |
| Direct connection                                          | metadata read with the author's credentials, not production's; `method` says so       |
| Collation `unsupported` (Snowflake, MySQL, Trino, …)       | collation facts `not_knowable_locally`; a string read over them is an unread contract |
| No lake proxy matching the destination                     | facts needing the destination are `not_knowable_locally`; the rest is still predicted |
| `storage=` on a direct connection, no matching local entry | today's `destination_missing` verdict: answered live, with its fix                    |

---

## Step 3: Worth it

**An `estimating` skill reference, and no new estimation tools.** The agent estimates from
`execute_query` aggregates (counts, `approx_count_distinct` at a grain, one scan with many filtered
`count()`s, no `count(distinct)` on a first pass), the stats API through `search_database_schema`, and
the simulation's path reports for the author's queries.

**Optimizing must not change the model's shape** ([the rule](#step-4-skills-land-with-2065-in-2039s-shape)):
no new, split or extracted source, restructured joins or moved fields as a first move.

**The tradeoff table**, shown before anything is proposed, has a row per candidate: queries served,
rows, size (rows × width), fan-out (pairs over parent rows, per inlined `join_many`), rollup reduction,
build cost × cadence, savings × query frequency, each with method and band (#1599's rule), and whether
it changes the shape.

**Thresholds** (`docs/materialization-v2-plan.md`, T7 Skills): flag fan-out above 10, a rollup cutting
rows less than 10×, a table over an author-set size, an extension keeping most parent rows. Candidates
come in two tiers:

1. **Annotations on the existing shape:** `#(materialize)` and its options (`inline=` or reference
   joins, `storage=` or the database tier), `#(rollup)` on existing measures, `#@ persist` on existing
   views and queries, refresh and incremental settings.
2. **Last resort, shape changes:** a child-grain source, a selective extension, a domain rollup source,
   any restructuring; each with its diff, approved one by one.

**Kept from #945** (Girish's skills, minus v1 tag placement and the probe package): the
**narrow-table rule** (a narrow table backs a source only if the source statically pins everything it
narrows on, or a caller-varied filter returns empty); **measure first** (per-entity rows, filter
selectivity, then grain and fan-out censuses); and **honesty** (catalog facts apart from counted ones,
unmeasured things listed, predictions recorded against actuals). #945 and #1599 then close.

**Skill rules:** an estimate query returning more than one row is a smell; through a proxy,
`conn.sql()` and table functions (BigQuery's job history) are unreachable, so build cost is the
labelled table-stats band.

---

## Step 4: Skills, shipped in #2065, in #2039's shape

The content shipped in #2065. In #2039's shape a new bundled skill name is a
breaking change, so it goes into existing skills: the **validate-before-publish workflow** is a section
of `malloy-materialization/SKILL.md`, reached from `malloy-modeling` once a model works and run by
`malloy-publish`. A package can make it a named job: a `workflows` entry following that section, with
its `default` set. Its text states the rule: **tune performance and cost with annotations on the model
as it is; change the model's shape only as a last resort, showing the diff and getting explicit
approval for each change.**

**The workflow:** check and fix refusals; save and read each item's `state` and `facts`; run the
author's queries and read their path reports; estimate and show the tradeoff table; get the
annotations approved as a set, and any shape change individually with its diff; apply and re-read.

**Content** (each change regenerates the MCP skills bundle and `tools_list.golden.json`):

- `malloy-materialization/reference/estimating.md`: step 3, the up-front question of whether and
  what to materialize. `reference/tuning.md` keeps tuning what is already annotated; each links to the
  other.
- `malloy-materialization/SKILL.md`:
  - the workflow;
  - the "why does this answer live" ladder, each rung with its field and fix: `refused` with
    `refusedSources`, `awaiting_build`, `served_copy` with `notServedIn`, `upstream_table_unusable`,
    `upstream_contract_insufficient` (#2076, merged), `upstream_contract_unread` (#2077, merged), `free_parameter`
    (#2080, a `#(materialize)` source with an unbound parameter), collation refusals, and
    `storage_source_unsupported` with what simulation shows instead;
  - the standalone-build guidance ("Trigger one explicitly (`malloy-pub materialize …`)" and rung 0,
    "Did a build actually run?"): with simulation on in a scaffold, those builds answer 409, so say to
    restart with `--no-materialize-simulate` for a real local build;
  - one line on the `#@ preaggregate` synonym (designed in #2069, shipped in the persist flip, #2085): it is read as `#(rollup)` and warns, so write
    `#(rollup)`.
- `reference/chaining.md`: the named-base rule (below). The fix has landed: `chainedStringReads`
  (`mat/plan/build_plan.ts`, through `chainBuildBaseOf` in `mat/reads/result_reads.ts`) follows a
  field an inline extend declares through its expression to the named upstream's columns (the build
  side of #2073's `stringPaths` fix), so the rule and its shape-change approval now cover only reads
  still untraced, and the named-base remedy only an unnamed or ambiguous base.
- `reference/storage.md`: collation as the destination's byte-exact compare, and what it means for an
  upstream's string columns.
- One-line pointers in `malloy-model`, `malloy-modeling` and `malloy-source-unreachable` (a slow source
  is not unreachable; tell "Access denied" from `INHERITED_FILTER_UNVERIFIED`, #2070).

**The named-base rule.** The destination compares strings byte for byte. Publisher checks that each
string the downstream groups, orders or filters compares there as it does live, following it to a
stored upstream's column through a named base, or through the fields an inline extend of a stored
base declares, and judges it only by the names the upstream's table holds its column under. A read
it cannot follow there is refused. A named base is the remedy only for a query over an unnamed query
or over a base more than one source declares. A string read through a join to a source not
stored in the downstream's destination needs the join pointed at a source stored there. Raw SQL (a `sql_` function, a `name!(…)` call) is
never built over a stored table, named base or not. The shapes below are the ones
`stacked_storage_inline_extend_collation.component.spec.ts` builds against Postgres: a `#@ persist`
downstream over a `#@ persist` base. A `#(materialize)` downstream over an extend of a
`#(materialize)` base is built from the warehouse instead, unstacked, so the rule does not reach it.

```malloy
// Builds: the downstream reads a NAMED stored base.
#@ persist storage="lake"
source: orders_base is warehouse.table('sales.orders') -> { select: * } extend {
  dimension: region_name is upper(region)
}

#@ persist storage="lake"
source: orders_by_region is orders_base -> {
  group_by: region_name
  aggregate: order_count is count()
}
```

```malloy
// Builds too: `r` is followed to orders_base.region_name, so to `region`.
#@ persist storage="lake"
source: orders_by_region is (orders_base extend { dimension: r is lower(region_name) }) -> {
  group_by: r
  aggregate: order_count is count()
}
```

```malloy
// Refused, and answered live: `r` is raw SQL, which no chained build carries, named base or not.
#@ persist storage="lake"
source: orders_by_region is (orders_base extend { dimension: r is sql_string("lower(${region_name})") }) -> {
  group_by: r
  aggregate: order_count is count()
}
```

---

## The authoring journey: what remains

**Shipped** (on `origin/main`):

- **Settings cleanup:** `persist.storageMode`, `persist.collisionEnforcementEnabled` and
  `materialize.gatedSources` removed (#2087); the settings batch (#2102). A scaffolded `npm start`
  passes `--materialize-simulate`, and `npm start -- --no-materialize-simulate` opts out (#2121).
- **Step 1:** `--check`, the strict readiness probe and one `materializationSummary` (#1934).
- **MCP `execute_query`** returns `servedFrom` and a compact `path` (#2094).
- **The stats API:** column metadata (collations included) and table stats (#2086); DuckLake table
  stats from the catalog (#2107); the DuckDB and MotherDuck row estimate (#2125).
- **Step 2, simulation over direct connections:** plan, simulated build, bind, live rows, facts,
  watch mode (#2097), with follow-ups (#2120, #2129, #2134).
- **The dry-run publish** carries `materializationSummary` (#2113), on the serving worker as Credible's
  `PackageDryRunService` already calls it.
- **`not_rerooted` as a defect signal** and **the CLI:** `materialize --wait` prints the summary, sends
  `--source` as `sourceNames`, waits 900 s by default, and exits 2 for a built item answering live
  (#2099).
- **Step 4, the skills:** the authoring rule and the validate-before-publish workflow (#2065), with
  `reference/estimating.md`.

**Remains:**

- **Credible, for predicting the host** through a `publisher` proxy: forward `include=collations`
  on `getTable`; the metadata-only DuckLake proxy in `storageDestinations`
  ([above](#the-hosts-ducklake-as-a-metadata-only-proxy)); forward the stats GETs; and turn `cred dev`
  simulation on by default from the release that ships #2097. Until each lands, its facts are
  `not_knowable_locally`.
- **Refusals that say what, why and what to do:** shipped for the string-read refusals
  (`mat/domain/string_reads.ts` and its callers in `plan/build_plan.ts` and
  `run/storage_build_strategy.ts`). Each names the column and the upstream whose table records it,
  says why the byte-exact destination cannot answer as live does (a collation the table records,
  reads never recorded, no contract on record, a warehouse table nothing stores), and ends in the
  author's action: rebuild the upstream, make the upstream's read find byte order (Postgres: a `C`
  collation; DuckDB: no `default_collation` and no `COLLATE` in any table, view or macro the instance
  holds; BigQuery: no collation on the tables it reads and no `COLLATE` in its SQL), materialize the warehouse source (declaring an
  inline table as a named source first), or drop `storage=` so the chain builds in the warehouse;
  one awaiting a capability read says the plan is derived again once it lands, and reads Publisher
  did not record, or could not trace to a given upstream, say to report it (a source under a
  dot-directory records none, which moving its file clears).
- **The simulated stacked-build contract:** shipped. A simulated `storage=` build stacked on stored
  tables applies `gateExactThrough` (`mat/domain/column_contract.ts`) to its stacked-on contracts as
  a real build does, so it reports a gate kept only where the real build would. Its string verdicts
  still come from the live read rather than from the stacked-on contracts (`weakestStringVerdict`).
- **Later** ([out of scope](#later-out-of-scope)): `compare`, a SQL cost estimate (`estimate-sql`),
  build-cost calibration, and the open [DuckLake-branch question](#next-rung-a-draft-on-a-branch-future).

---

## Next rung: a draft on a branch (future)

After working locally, an author will validate in a **draft package on a DuckLake branch on the
service**: real builds over real data, under host credentials. **Publishing merges the draft and its
branch into the main line**, ideally carrying its tables over unrebuilt. The branch is out of scope;
these constraints, honoured now, keep it open:

1. **Mode, not a boolean**, with shapes otherwise identical ([step 2.3](#3-bind-and-serve-through-the-real-router)).
2. **One manifest shape.** A simulated entry is a draft's or a published entry's shape with a `state`,
   so a draft has nothing to translate.
3. **Addresses never name the branch (invariant)**, so a table built on a branch sits where main would
   put it and merge can carry it over. A branch is a catalog session, never a destination name, since
   `persist.addressIncludesDestination` (`server/settings/registry/storage.ts`) folds the destination
   into the address; and since a `scope: "version"` package names tables per version
   (`docs/package-versions.md`, Materializations), a draft builds under the version id it will publish
   as.
4. **The host manifest a branch forks from uses the `ManifestReference` shape** (`api-doc.yaml`), as
   the future host-manifest route will.
5. **Simulation predicts, the draft measures:** a draft build's refusals, rows, bytes and build time
   are recorded against the predictions, calibrating the estimating skill (`compare` in miniature).
6. **Package versions.** A draft is an unpublished package version (#1572). Moving its tables into the
   main line is **carrying over**, never "promoting", which already means moving `latest`.
7. **Merge semantics.** If main moved since the fork, the merge replans against it with
   `--plan-diff`'s comparison (#2078), carrying over what matches and rebuilding or refusing the rest.

**Open question: the database tier has no DuckLake branch.** Options: drafts cover storage-tier tables
only at first, with database-tier sources live or simulated inside a draft; a per-draft warehouse
schema; or zero-copy clones where the warehouse has them (Snowflake, BigQuery).

---

## Later, out of scope

**`compare` (T6), hosted and post-publish:** did it pay? It splits Credible's workload log where a
table started serving and compares each query shape before and after (hit rate, bytes, latency)
against the build cost, calibrating the estimating skill. #1607 (stats on built tables) waits for it.

**Host contracts and build records**, a future Credible route. Contracts, `producer` and freshness
(`ManifestReference` shape, read like an instructed build's `referenceManifest` via
`referenceManifestToEntries`, never bound) would turn the predicted reuse into a verdict and show stale
or unread upstream contracts (#2076, #2077) as "this deploy will rebuild X"; build records (elapsed
time, bytes scanned and billed) would calibrate build time.

**Build limits** (the worker's DuckDB bound, maximum table size, timeout): a configured value or a
future Credible route, since they are not a connection property.

**`estimate-sql`, deferred from the stats API:** a dry run (BigQuery) or `EXPLAIN` (Snowflake,
Postgres, DuckDB) of a build's SQL. Malloy's `Connection.estimateQueryCost` exists; it is refused only
in the compile-only stand-in (`server/service/connection.ts`), and through a proxy db-publisher
returns `{}`, so Credible would have to implement it. It would catch warehouse-side build failures
before publishing, give real build bytes, and confirm predicted output types.

**Draft-rung ideas:** shareable previews; a git PR opening a draft; cost and TTL caps with
abandoned-branch cleanup; author-and-reviewer access through the gateway; the plan-diff in review.

---

## Phasing and critical path

```
settings cleanup (#2087, #2102) ─────────────┐
#1934 + summary ─────────────────────────────┤
execute_query servedFrom + path (#2094) ─────┼──> simulation over direct connections (#2097) ──> skills (#2065)
stats API (#2086, #2107, #2125) ─────────────┘                                    shipped ─────────┘
                    │
                    └──> Credible: forward collations + stats, metadata-only lake proxy,
                         cred dev simulation on ──> predicting the host           remains
```

- **Shipped:** everything left of Credible's arrow, plus the dry-run summary (#2113), the CLI and
  `not_rerooted` (#2099), and the scaffolded simulate default (#2121).
- **Next:** Credible's forwarding and lake proxy. Publisher still owes reading the lake proxy: the
  planner does not read a `publisher` destination entry yet, so a host's destination is reported as
  not declared here, or as a proxy when one is declared.
- **After:** `compare`, `estimate-sql` and build-cost calibration; the draft rung needs DuckLake
  branches and an answer for the database tier.

---

## Decisions (decided 2026-11-28)

Settled first: the direction, live rows, refusing builds under simulation, cached metadata, no new
estimation tools, the draft-rung constraints. Then:

1. **Summary:** one function, on four surfaces.
2. **Seam:** #1934 owns "load, report, exit"; #1577 rebases onto it.
3. **Stats API:** the envelope above; proxies forward to Credible, which serves the two GETs on v0,
   since db-publisher's proxy uses v0 paths, unless the proxy re-roots to `/api/v1`.
4. **Agent entry point:** `search_database_schema` with `tableName`; no new tool.
5. **Host destination:** the host's DuckLake as a metadata-only proxy connection (Credible signed off,
   with the allowlist above), declared only in `storageDestinations`, in simulation only; limits,
   contracts and build records deferred.
6. **Guard:** proposed key `materialize.simulate`, variable and flag only (`fileForbidden`); enforced
   at the service and reclaimer seam (no scheduler, no reclaim, no host-manifest bind or run-store
   rebind anywhere on the server); the refusals above, including destination and admin writes and
   queries through a destination's proxy; kept off hosted workers by being an explicit opt-in, with no
   loopback check, since it makes no materialization write; version, package and environment deletes,
   version archive and runtime watch-mode changes refused.
7. **Scaffolded `npm start`:** simulation on.
8. **Answer fields:** one `mode`; a new `tableSql`, and `measuredOn`, in every mode, also in the
   access record, metrics and workload log; `basis` on gap facts; build SQL `unvalidated`;
   `servedFrom` and a compact `path` in MCP `execute_query`.
9. **Estimate query returning more than one row:** a skill rule only.
10. **Workflow:** a section of `malloy-materialization`, entered from `malloy-modeling` and
    `malloy-publish`; the scaffolder writes no workflow entry.
11. **CLI built but not served:** exit 2.
12. **Dry run on the serving worker:** done; already met for hosted cells, which run
    `frozenConfig: false` and preview on a worker serving the package when one is available (see above).
13. **Model shape:** optimize with annotations; a shape change is a last resort, approved individually
    with its diff.
14. **Key-uniqueness verdicts:** predicted from one aggregate query per key (`count()` against
    `count(distinct key)`), labelled `predicted` ([step 2.5](#5-gaps-and-how-each-is-filled)).
15. **Refusal scope:** while simulation is on, every build on the server is refused, not only builds
    of watched packages ([step 2.7](#7-the-guard)).
16. **Host settings:** none forwarded. `persist.storageMode` and `persist.collisionEnforcementEnabled`
    are removed (always on, always enforced), `materialize.gatedSources` will be hardcoded off until
    its security review, and `persist.addressIncludesDestination` is kept, read locally; hosted cells pin
    it `false`, and a mismatch makes predicted addresses wrong
    ([step 2.1](#1-load-and-plan-predicting-the-host)).

**Open:**

- **The database tier on a DuckLake branch** ([Next rung](#next-rung-a-draft-on-a-branch-future)).
