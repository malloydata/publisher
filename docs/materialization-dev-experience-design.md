# Materialization developer experience (design)

Status: design for review. Nothing here is implemented. Every new setting, contract value or
behaviour change is marked **[sign-off]** and collected in [Decisions for Kyle](#decisions-for-kyle).
The doc gives phases, dependencies and the critical path, and no effort or calendar estimates.

Author-facing examples follow the authoring rule (#2065): `#(materialize)` for sources, `#@ persist`
only for named queries and views, `#(rollup)` for metrics, never `#@ preaggregate`.

Citations are `file:line` against `origin/main` at `7d19e2288`. `server/...` is
`packages/server/src/...`, `mat/...` is `packages/server/src/service/materialization/...`, and
`cli/...` is `packages/cli/src/...`.

---

## The direction

**Local materialization dev ex means validating, not materializing.** Before publishing to Credible,
an author learns on their own machine whether their materializations are **valid**, **will build**,
**will serve** the queries they care about, and are **worth it**.

No table is written locally, and no rows are pulled beyond the live queries an author already runs.
Pulling service data down is a security and compliance problem, so copying data, even a sample, is out.

**One local Publisher, one workflow.** This is the local Publisher authors already run for modeling
and data apps: `npx @malloy-publisher/server` or a scaffolded workspace's `npm start`, in watch mode,
with the agent on MCP. Materialization adds steps inside the existing skills and workflow, not a
separate server, API or track.

- **An OSS author** uses direct warehouse connections, so the plan is real, checked with the author's
  credentials.
- **A Credible author** uses `type: "publisher"` proxy connections from Credible's dev command, so the
  plan predicts the host. Metadata calls forward to Credible, answered with the host's credentials, and
  a read-only [host snapshot](#the-host-snapshot) supplies the rest.

| Step                                                              | Answers                       | Mechanism                                                        |
| ----------------------------------------------------------------- | ----------------------------- | ---------------------------------------------------------------- |
| [1. Valid](#step-1-valid)                                         | Does it load and plan?        | `--check` (#1934) and one per-source summary                     |
| [2. Simulated materialization](#step-2-simulated-materialization) | Will it build? Will it serve? | Plan, simulate the build, bind and serve through the real router |
| [3. Worth it](#step-3-worth-it)                                   | Is it worth building?         | An `estimating` skill reference over existing tools              |
| [4. Skills](#step-4-skills-land-with-2065-in-2039s-shape)         | How does an agent drive it?   | Skill content shipping with #2065, in #2039's shape              |

Steps 2 and 3 read the warehouse through one new surface, the
[connection stats API](#the-connection-stats-api). Kyle builds the simulation mode and the estimating
reference himself.

An earlier draft wrote tables locally and pulled rows through the proxy; it and its decisions are
withdrawn.

---

## Step 1: Valid

**Finish #1934.** Kyle's draft adds `--check` (load every configured package from a fresh temporary
root with no listener, print findings, exit 0, 1 or 2) and `GET /health/readiness?strict=true`. It is
rebased and finished as drafted, plus the summary below.

**One per-source summary [sign-off].** Today what a source will do is spread over the plan's
refusals, the serve verdicts (`mat/serve_verdicts.ts`) and the dry run's `servePath`
(`withCutoverPaths`, `mat/serve_verdicts.ts:624-697`). One pure function,
`materializationSummary(pkg)`, reads them and returns one row per materialized item: each
`#(materialize)` source, `#@ persist` view or query, and `#(rollup)`.

| Field         | Values                                                                                                      |
| ------------- | ----------------------------------------------------------------------------------------------------------- |
| `name`        | as the author wrote it                                                                                      |
| `tier`        | `database` or `storage`                                                                                     |
| `destination` | the warehouse connection, or the storage destination's name                                                 |
| `state`       | `built`, `awaiting_build`, `refused`, `simulated`                                                           |
| `serves`      | `serves`, `live`, or `not_judged` (a refused item)                                                          |
| `reason`      | the refusal or live reason's code, as the verdict carries it                                                |
| `fix`         | the first `fixes` entry                                                                                     |
| `facts`       | under simulation, the [facts that fill its gaps](#5-what-a-simulation-cannot-see-and-how-it-fills-each-gap) |

The one function feeds three surfaces:

- **`--check`** prints one line per item. An invalid annotation already fails the load; a valid but
  unbuildable item is a warning, so `--check-fail-on-warnings` fails CI on it.
- **`compile_model` at scope `package`** returns it as `materialization`, before a save. Today that
  scope reports refusals and unbuilt items only (`server/mcp/tools/compile_tool.ts:57`).
- **`reload_package`** returns it, and `get_status` its counts. Today `reload_package` returns only
  `warnings` (`server/mcp/tools/reload_package_tool.ts:122-126`).

**One seam with #1577.** #1577's `--compile-package` is another launch mode that loads without
serving and exits. Both share one "load, report, exit" entry in `server.ts` (temporary root, config
pin, exit codes, signals); whichever lands second moves onto it **[sign-off]** on the order.

---

## The connection stats API

Simulation and estimating need warehouse metadata that today only the build reads: the collation
readers (`mat/serve/collation/index.ts:24-40`: DuckDB, Postgres, BigQuery, with BigQuery's build read
in `bigquery_build.ts`, fixed by #2049), the contract capture
(`mat/run/column_contract_capture.ts:125-230`) and the native-type catalog read
(`mat/run/warehouse_sql.ts:1135`). That code moves behind the connection resource, and the build and
simulation both call it **[sign-off]**.

**Three operations**, in the `/api/v1` connection resource (`api-doc.v1.yaml`, from #1563):

| Operation         | Route                                                          | Returns                                                                                                                                      |
| ----------------- | -------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| Column metadata   | `GET …/connections/{c}/schemas/{s}/tables/{t}/column-metadata` | each column's native type and collation, and the database default collation                                                                  |
| SQL cost estimate | `POST …/connections/{c}:estimate-sql`, body `{ statement }`    | `valid`, or the warehouse's error; bytes scanned where the warehouse reports it; the statement's output schema. Never executes the statement |
| Table stats       | `GET …/connections/{c}/schemas/{s}/tables/{t}/stats`           | row count, bytes, last modified. Partitioning and clustering are left out of the first cut                                                   |

The estimate is a BigQuery dry run, or `EXPLAIN` on Snowflake and Postgres (and DuckDB where it
applies). Malloy's `Connection` already carries `estimateQueryCost`, which the compile-only
destination stubs out today (`server/service/connection.ts:1095`), so BigQuery's part exists.

**The response envelope [sign-off]:**

- every response carries `method` (`catalog`, `counted`, `sampled`, `history`, `host`) and `asOf`;
- an error band only where the number is approximate (Postgres `reltuples`), not where it is exact
  (BigQuery's catalog row count);
- an operation a connection cannot answer returns `unsupported` with a reason, so there is no separate
  capabilities call. For example, Snowflake has no collation reader today, so its column metadata
  returns types with collation `unsupported`.

**Who answers:**

- **A direct connection** answers from Publisher's own per-warehouse code.
- **A `type: "publisher"` proxy connection** forwards the call to Credible, which answers with the
  host's credentials and may serve cached or fleet statistics (`method: "host"`). This is what makes
  simulation's inputs equal the host's. Collation is the case that needs it: the host's service account
  can see a different default collation from the author's.
- **Metadata and aggregates only, never rows.** No operation has a field that can hold a row, so the
  API's shape is the guard. That is also why the estimate is its own operation and not a mode of
  `run-sql`: `run-sql` returns rows and is recorded as `ungated` (`api-doc.v1.yaml:3297-3310`).

**v0.** The local Publisher calls these in-process, so it needs no route. A v0 route is needed only if
the proxy has to forward to a Credible host that does not serve `/api/v1` yet **[sign-off]**.

**The agent's entry point** is `search_database_schema`, extended rather than joined by a new tool:
with `tableName` it also returns column metadata and table stats, and a new `estimateSql` argument
runs the cost operation on that connection **[sign-off]**.

**Deferred, and what covers each meanwhile:** cardinality at a grain (the skill runs
`approx_count_distinct` through `execute_query`, one aggregate row); cost basis (the skill asks the
author or reads configuration); query history (Credible's workload log, which goes with
[`compare`](#later-out-of-scope)); capabilities (`unsupported` replies).

---

## Step 2: Simulated materialization

Simulation answers "will it build" and "will it be used" with the real pipeline: plan, build up to
the point of writing data, then bind and serve through the real router and governor. It skips only
the data.

### 1. Load and plan, predicting the host

A package loads and plans as today, except for a proxy connection. **Today** a `storage=` source on
a `publisher` connection is refused by the first eligibility check, `assertStorageBuildReadsConnection`
(`mat/plan/materialization_eligibility.ts:127`, `:204-230`), with `storage_source_unsupported`, "the
host builds it" (`mat/domain/source_connection_type.ts:45-58`). The checks after it (parameters,
givens, merge keys, gates) and the served-copy checks never run, so every reason the host would refuse
is hidden.

**Under simulation** a proxy source is planned as the host would plan it, from two inputs:

- **The remote connection's type.** The proxy resolves it at runtime
  (`server/service/dialects/publisher.ts:1-8`); the plan uses it in place of `publisher` for every
  connection-type decision (`connectionTypes` in `TierGateInputs`).
- **The host's destination descriptor** (type, `destinationSchema`, collation behaviour), from the
  host snapshot.

Without a snapshot, a `storage=` proxy source keeps today's refusal, with the message extended to
"run Credible's dev command to predict the host's plan". Outside simulation nothing changes.

### 2. Simulate the build

The build runs up to execution and emits every artifact a real build produces except the data: the
build SQL (`buildSQLOf`, `mat/plan/addressing.ts:232-238`, the string the CTAS wraps at
`mat/run/database_build_strategy.ts:213`); the table address and name; the column schema, from the
build query's compile, as `previewStorageBindings` already declares it
(`mat/serve_verdicts.ts:705-730`); the column contract, from the column-metadata operation through the
contract writer (`compareFrom` lands with #2077); and the manifest entry `ManifestCommitter`
(`mat/run/manifest_committer.ts:123`) would commit, marked `simulated: true`.

Each build SQL is validated with the cost-estimate operation. That catches SQL, permission and
dialect failures before publish, and returns bytes for step 3. A failure is a simulated build failure
with the warehouse's message, coded as a real build failure would be
(`mat/run/build_failure_class.ts`).

**Through a proxy**, validation forwards to Credible, which implements `estimate-sql` with the host's
credentials. That is a Credible ask **[sign-off]**: until it lands, a proxy source's build SQL is
`unvalidated`, never `valid`.

### 3. Bind the simulated manifest and serve through the real router

The simulated manifest binds as a real one does (`Binding`, `makeSnapshot` and `pin` at
`mat/domain/binding.ts:55`, `:234`, `:331`). The served copy re-roots onto placeholder tables declared
from the simulated schemas, which are never created. The dry run's preview already does this:
`previewServedCopy` (`server/service/model.ts:3490-3533`) compiles a served copy over bindings declared
from the plan's output columns, against a compile-only destination config.

Each query then runs `server/service/model_serving.ts`'s six stages: pin (`:394-404`), prepare
(`:461`), route (`:622`) over the simulated bindings, govern (`:684`) on the routed answer, run
(`:927`) and report (`:1212`). Every surface (`execute_query`, reports, data apps, the Console) gets
the path report, statuses and denials a materialized server would return, plus a marker
**[sign-off]**: `simulated: true` on `path.servedBy` and on each simulated manifest entry and serve
verdict, and a `simulation` block on `GET /status` (on, which environments, and whether a host
snapshot is loaded, with its `takenAt`).

### 4. Rows come back live

Decided: a query routed to a simulated table runs the caller's live compile, and the answer carries
the SQL that would have run on the table, as `path.servedBy.simulatedSql` **[sign-off]**.

The run stage already has this branch. A stored read that fails is retried live, governed to live's
ceiling (`model_serving.ts:1018-1080`, `retryLive` at `:1098-1147`). Simulation takes that branch by
construction, with two differences: `servedFrom` stays the routed answer's (marked simulated) rather
than `live_fallback`, and no failure metric is recorded.

The rows are correct because served must equal live (the R4 invariant). Latency and cost are live's,
so the path report carries `measuredOn: "live"` **[sign-off]**, and no skill quotes a simulated
latency as the table's.

### 5. What a simulation cannot see, and how it fills each gap

A simulation cannot read a table that does not exist. It fills each gap from the connection stats
API and the host snapshot, and labels each fact with `basis` (`exact`, `predicted`,
`not_knowable_locally`), `method` and, where approximate, a band **[sign-off]**. Nothing is guessed
silently.

| Gap                        | How it is filled                                                                                                                                                                                                                                                          | Basis                                                          |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| Stored types               | The destination's type mapping, run statically over each column with the rules the build applies (`mat/stored_column_types.ts:116`, `:149`; `mat/domain/live_float4.ts:49`; `mat/domain/lossless_widening.ts:108`).                                                       | `predicted` (storage); `exact` (database tier, same warehouse) |
| Collation                  | Source side from column metadata; destination side from the snapshot's descriptor (DuckLake is binary, a database tier uses the warehouse's own). The existing judgement (`mat/domain/collation.ts`) runs over both.                                                      | `exact` given the descriptor                                   |
| Row counts                 | Table stats for base tables; count and approximate-distinct queries at the grain via the estimating skill; for a package already published, the snapshot manifest's `rowCount`.                                                                                           | per method, with a band where approximate                      |
| Build time, cost, limits   | Estimated bytes times throughput calibrated from the snapshot's build records gives a time and cost band. Estimated rows times width is checked against the snapshot's limits (for example the worker DuckDB bound); an overrun is a predicted refusal.                   | `predicted`                                                    |
| Tables already on the host | The snapshot's manifest, as a reference: it predicts reuse against rebuild and address changes (the comparison #2078's `--plan-diff` makes), and supplies upstream contracts, so a stale or unread contract (#2076, #2077) shows locally as "this deploy will rebuild X". | `exact` as of the snapshot's `takenAt`                         |

**Without a snapshot** (OSS, direct connections): the first three rows work from the connection stats
API, with the destination descriptor taken from the local `storageDestinations` config. Build time,
limits and host tables are `not_knowable_locally`, and say so.

**Reading a host manifest is not binding one.** The guard refuses binding a manifest. The snapshot's
entries are never bound or served from. They are read the way an instructed build reads its
`referenceManifest` (`referenceManifestToEntries`, `mat/run/manifest_committer.ts:669-700`;
`ManifestReference`, `api-doc.yaml:12087`): as upstream facts a plan compares against.

### The host snapshot

A new contract with Credible **[sign-off]**: one JSON file, written by Credible's dev command, named
by a launch setting, and read at startup and on an explicit reload. It carries only what no
connection can answer, and no rows or credentials. Collations and table statistics come from the
connection stats API instead.

| Field                           | Contents                                                                                                                                                                      |
| ------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `snapshotVersion`, `takenAt`    | format version; when it was taken                                                                                                                                             |
| `destinations[]`                | the descriptor: `name`, `type`, `destinationSchema`, `collation` (`binary` or `warehouse`), stored-type family                                                                |
| `limits`                        | what a build is held to: worker DuckDB memory bound, maximum table bytes and rows, build timeout                                                                              |
| `packages[].name`, `manifest[]` | the package's current host entries, in `ManifestReference` shape: address, `physicalTableName`, `schema`, `nativeSchema`, `contract` (with `producer`), `builtAt`, `rowCount` |
| `packages[].builds[]`           | recent build records per address: elapsed time, bytes scanned, bytes billed                                                                                                   |

### 6. Watch mode, with no publish

Simulation is part of watch mode's recompile. It applies only to packages mounted in place by
`--watch-env`, the author's working tree; a published version stays immutable and is planned as
today, even on the same server. The author never publishes to the local Publisher. A save that
compiles re-runs plan, simulated build and rebind, so every surface reflects the edit at once. A save
that fails to compile keeps the previous simulation and marks the package `stale: true`, as watch mode
does for models (AGENTS.md section 6).

**Caching.** Cost estimates and column metadata are cached in memory, keyed by build SQL text and
table address, so a save calls the warehouse only for sources whose build SQL changed.

**Freshness.** A watch save reuses the warehouse columns it already has; only a reload reads them again
(AGENTS.md line 240). A warehouse schema or permission change needs an explicit `reload_package`, which
also clears the cache and re-reads the snapshot. The skills say so.

**Startup.** `--watch-env` is a launch setting (`server/settings/registry/launch.ts:59-68`). The
mount is made on a first boot over empty storage or with `--init`; a package published earlier
without watch mode needs `--watch-env <env> --init` once (AGENTS.md line 253). A scaffolded
`npm start` is already in watch mode.

### 7. The guard

Simulation is a local launch mode, never on a hosted worker, and it writes nothing: no table, no
manifest commit, no table drop, no ledger entry. The build session is never opened.

**Settings [sign-off].** `simulateMaterialization` (`PUBLISHER_SIMULATE_MATERIALIZATION`,
`--simulate-materialization`, `--no-simulate-materialization`, default `false`) and `hostSnapshot`
(`PUBLISHER_HOST_SNAPSHOT`, `--host-snapshot <path>`, which takes a value and so joins
`SERVER_VALUE_FLAGS` in `packages/create-malloy-package/src/scaffold.ts`). Both are a variable and a
flag only, never a file key, so a config that travels to a hosted cell cannot carry them; that
widens `kind: "launch"` or adds a `fileForbidden` property. A scaffolded `npm start` could turn
simulation on by default **[sign-off]**.

**Refusals [sign-off].**

- Startup fails (`PUBLISHER_INIT_FAILED`) with simulation on and `frozenConfig` on
  (`server/settings/registry/server.ts:11`), or with no watched environment.
- A watched package whose `publisher.json` declares a `manifestLocation` fails to load, code
  `simulation-manifest-bound`.
- On a watched package, a manifest `PATCH` and every `POST …/materializations`, instructed
  (`server/controller/materialization.controller.ts:200-240`) or not, answer 409
  `SIMULATION_ACTIVE`.

**Why every build is refused, not only instructed ones.** A real build would commit a real manifest
beside the simulated one, so a package would serve from a mix of real and placeholder tables and every
path report would be silently wrong; and it would write to the warehouse. An author who wants a real
local build restarts with `--no-simulate-materialization`, which is today's behaviour.

**Failure modes, and what each reports:**

- **Warehouse or proxy unreachable:** the item is `unvalidated` with the cause; the rest of the
  simulation stands, and a reload retries.
- **Direct connection:** validation proves the SQL runs as the author, not as production's service
  account, and says so with `validatedAs: "author"` (`"host"` through a proxy).
- **Collation `unsupported`** (Snowflake today): collation facts are `not_knowable_locally`, and a
  string read over them is judged as an unread contract is.
- **Snapshot for another package, or of an unknown format:** ignored with a warning, as if absent.
- **Stale snapshot:** every fact from it names `takenAt`; the dev command refreshes it.

### Why this beats a separate dry-run or what-if API

It is the real serving code, so it cannot drift, where a what-if route re-implements routing. Every
surface (`execute_query`, reports, data apps, the Console) shows it for free. And skills read the same
fields as in production: `servedBy`, `notServedIn` and the verdict's reason, simulated or not.

#1611 (Kyle's parked what-if over v1) proved the core: routing over placeholder tables, with tests
comparing each prediction against a real build's path report. Its `routeWithoutRunning` and its
binding declared from Malloy types are rewritten into this mode, its v0 route is dropped, and it
closes when this lands.

---

## Step 3: Worth it

**An `estimating` skill reference, and no new estimation tools.** The agent estimates from
`execute_query` aggregates (counts, `approx_count_distinct` at a grain, one scan with many filtered
`count()`s; no `count(distinct)` on a first pass), table stats and column metadata through
`search_database_schema`, bytes from the cost estimate (the simulation's, or `estimateSql` on a
candidate's SQL), and the simulation's path reports for the queries the author cares about.

**The tradeoff table.** Before proposing any annotation, the agent shows one row per candidate shape:
shapes served (which of the author's queries route to it), rows, size (rows × width), fan-out (pairs
over parent rows, per inlined `join_many`), rollup reduction, build cost × cadence, and savings ×
query frequency. Each number carries its method and band, #1599's rule. Nothing is applied without the
author's approval.

**Thresholds** come from `docs/materialization-v2-plan.md:1449-1455`: flag fan-out above 10, a rollup
that cuts rows by less than 10×, a table above a size the author sets, and an extension that keeps
most of its parent's rows. Offer the cheaper shapes first: a reference join, a child-grain source, a
selective extension, a domain rollup, incremental refresh.

**Kept from #945** (Girish's inventory and design skills):

- **The narrow-table safety rule:** a narrow table backs a source only when the source statically pins
  everything the table narrows on; otherwise a caller-varied filter returns empty, not slow.
- **The measure-first method:** per-entity rows against the population, the selectivity of each
  hard-coded filter, then a grain census and a fan-out census.
- **The honesty rules:** label catalog facts apart from counted ones, list what could not be measured
  and why, and record predicted against actual once a build exists.

Dropped: its v1 tag placement and its hand-built probe package, which the stats API replaces. #945
and #1599 (row-count estimates, parked; its method-and-band rule carries over) close once this lands.

**Rules the skill states:** aggregates and metadata only, never rows, so an estimate query returning
more than one row is a smell; and `conn.sql()` and table functions such as BigQuery's job history are
unreachable through a proxy, so build cost comes from the cost estimate.

---

## Step 4: Skills land with #2065, in #2039's shape

#2065 (held) carries the authoring rule; the dev-ex skill content ships with it or stacked on it.
**In #2039's shape**, a skill is its whole directory, a package declares skill sets and workflows (a
workflow is instructions plus the sets it uses), Publisher runs nothing, and each new bundled skill
name is a breaking change. So the content goes into existing bundled skill directories (`estimating.md` is a
file of `skills/malloy-materialization/`, not a new skill), and the **validate-before-publish
workflow** is a section of `malloy-materialization/SKILL.md`, entered from steps the common skills
already have: `malloy-modeling` routes to it once a model works, and `malloy-publish` runs it before
publishing. A package that wants it as a named job declares a `workflows` entry whose instructions
follow that section, using its `default` set.

**The workflow:** (1) `--check` or `compile_model` at scope `package`, and fix each refusal; (2) save
with simulation on and read each item's `state` and `facts`; (3) run the queries the author cares
about and read each path report; (4) estimate and show the tradeoff table; (5) get approval; (6)
annotate, save, and re-read 2 and 3.

**Content:**

- `malloy-materialization/reference/estimating.md`: step 3.
- `malloy-materialization/SKILL.md`: the workflow; the "why does this answer live" ladder, each rung
  with the field to read and the fix (`refused` with its `refusedSources` record, `awaiting_build`,
  `served_copy` with its `notServedIn` reasons, `upstream_table_unusable`, `upstream_contract_unread`,
  collation refusals, `storage_source_unsupported` and what simulation shows instead); and one line on
  the `#@ preaggregate` synonym (#2069): it is read as `#(rollup)` and warns, so write `#(rollup)`.
- `malloy-materialization/reference/chaining.md`: the named-base rule, as the remedy for the
  string-read refusal until the planner follows reads through inline extends.
- `malloy-materialization/reference/storage.md`: collation, meaning the destination's byte-exact
  compare and what it means for an upstream's string columns.
- One-line pointers in `malloy-model`, `malloy-modeling` and `malloy-source-unreachable` (a slow
  source is not unreachable; tell "Access denied" from `INHERITED_FILTER_UNVERIFIED` (#2070)).

**The named-base rule, as the skill shows it:**

```malloy
// Builds: the downstream reads a NAMED stored base.
#(materialize) storage="lake"
source: orders_base is warehouse.table('sales.orders') extend {
  dimension: region_name is upper(region)
}

#(materialize) storage="lake"
source: orders_by_region is orders_base -> {
  group_by: region_name
  aggregate: order_count is count()
}
```

```malloy
// Refused today: the same downstream over an inline extend of the stored base.
#(materialize) storage="lake"
source: orders_by_region is (orders_base extend { dimension: r is lower(region_name) }) -> {
  group_by: r
  aggregate: order_count is count()
}
```

The build runs in the destination, which compares strings byte for byte. Publisher checks that each
string the downstream groups, orders or filters compares there as it does live, and it can follow
that string only to a named stored upstream.

Every skills change regenerates the MCP skills bundle and `server/mcp/testdata/tools_list.golden.json`.

---

## The authoring journey: what remains

Items from the earlier journey that still apply; simulation depends only on the first.

- **`servedFrom` and a compact `path` in MCP `execute_query` [sign-off]:** `servedBy` (tier and table,
  or `live`, plus `simulated`) and, for a live answer, the first skipped candidate's reason. Nothing in
  `server/mcp/` returns either today, and without it an agent cannot see a simulation's answer.
- **Refusal messages that name what, why and what to do:** "its string reads were not recorded"
  (`mat/domain/string_reads.ts:99`) names the downstream, the upstream and the named-base remedy;
  collation refusals (`:116-121`) name the upstream and destination.
- **`not_rerooted` as a defect signal:** count it, log it at WARN, and add a conservation test that
  every bound materialized source gets `serves` or a named reason.
- **The CLI, for real builds** (a server without simulation, or a hosted one): after
  `malloy-pub materialize --wait`, print the summary, one line per item; add `--source <name>`
  (repeatable, sent as `sourceNames`; today it sends only `forceRefresh` and `reseed`,
  `cli/commands/materializations.ts:113-119`); raise the `--wait` default from 120 s (`:138`) to
  900 s; and exit 2 when an item the run built answers `live` **[sign-off]**, widening exit 2 from
  "manifest not loaded" (`:150-162`).
- **Dry run on a frozen server [sign-off]:** a frozen config refuses `?dryRun=true`
  (`api-doc.yaml:1516-1518`). A setting lets a frozen hosted worker answer it, so the hosted publish
  can preview on the worker that will serve.

---

## Later, out of scope

**`compare` (T6).** After a table has been built and served for a while, `compare` splits the workload
log at the moment the table started serving and compares each query shape before and after (hit rate,
bytes, latency) against the table's build cost. It answers "did it pay?" and calibrates the
estimating skill against actuals. It is hosted and post-publish, reading Credible's workload log, so
it is not part of this plan. #1607 (stats on built tables, not the connection's table stats) stays
parked until `compare` is picked up.

---

## Phasing and critical path

```
#1934 + summary ─────────────────────────────┐
  (one seam with #1577)                      │
execute_query servedFrom + compact path ─────┼──> simulation over direct connections ──> skills with #2065
stats API: column metadata ──> cost estimate ┘      (plan, simulated build, bind,         (estimating.md,
             ──> table stats                         live rows, watch mode, guard)         workflow, ladder)
                    │
                    └──> Credible: forwarded stats operations + host snapshot ──> predicting the host
```

- **Critical path:** column metadata (the build moves onto it), then the cost estimate, then
  simulation over direct connections, then the skills.
- **Simulation over direct connections ships first.** It needs no Credible change and no snapshot.
- **Predicting the host** depends first on Credible answering column metadata for a proxy connection
  (the collation case), then on the forwarded cost estimate and the snapshot. Until each lands, the
  facts it would fill say `not_knowable_locally` or `unvalidated`.
- `execute_query`'s `servedFrom` lands before simulation, so an agent sees simulated answers on day
  one. Table stats can land after simulation. The refusal-message, `not_rerooted` and CLI items have
  no dependency.

---

## Decisions for Kyle

Each decision lists its options; the recommendation is in bold. Already decided, and so not listed: validating instead of materializing, predicting the host, rows answered live, refusing every
build on a watched package, caching by build SQL, and no new estimation tools.

1. **The per-source summary's fields** (name, tier, destination, state, serves, reason, fix, facts).
   - (a) **As listed, from one function, in `--check`, `compile_model` (package scope),
     `reload_package`, and counts in `get_status`.**
   - (b) Only `--check` and `reload_package`.
2. **The `--check` / `--compile-package` seam.**
   - (a) **#1934 lands first and owns the "load, report, exit" seam; #1577 rebases onto it.**
   - (b) #1577 first.
3. **The connection stats API's shape.**
   - (a) **Three operations: `…/tables/{t}/column-metadata`, `…/tables/{t}/stats`, and
     `…/connections/{c}:estimate-sql`, each with `method`, `asOf`, a band only where approximate, and
     `unsupported` with a reason.**
   - (b) Fold column metadata and stats into the existing `get-table` read, and the estimate into
     `run-sql` as a mode.
4. **Proxy forwarding.**
   - (a) **A proxy connection forwards all three operations to Credible, answered with the host's
     credentials (`method: "host"` for cached or fleet stats); a v0 route only if Credible does not
     serve `/api/v1` when the proxy needs it.**
   - (b) The local Publisher answers through the proxy's `sqlQuery` with its own catalog SQL.
5. **The agent entry point.**
   - (a) **Extend `search_database_schema`: with `tableName` it returns column metadata and table
     stats; `estimateSql` runs the cost estimate.**
   - (b) Column metadata and stats only, and the estimate reached through simulation alone.
6. **The host snapshot** (fields above).
   - (a) **A JSON file written by the dev command, named by `hostSnapshot`, read at startup and on
     reload, with manifest entries in `ManifestReference` shape.**
   - (b) A Publisher route the dev command POSTs it to.
   - (c) Publisher fetches it from a host URL.
7. **The settings and the guard's codes.**
   - (a) **`simulateMaterialization` and `hostSnapshot`, variable and flag only, through a new
     `fileForbidden` property; load error `simulation-manifest-bound`; 409 `SIMULATION_ACTIVE`;
     startup refusal with `frozenConfig` or no watched environment; no loopback-bind check, since
     nothing is written.**
   - (b) The same, filed under `kind: "launch"`, widening its meaning.
   - (c) Simulation implied by `--watch-env`, with no setting.
8. **Scaffolded `npm start`.**
   - (a) **Turns simulation on: it writes nothing and acts only on watched packages.**
   - (b) Off; the author opts in, and keeps local builds by default.
9. **The simulated answer's fields, on every surface.**
   - (a) **`simulated: true` on `servedBy`, entries and verdicts; `simulatedSql` and
     `measuredOn: "live"` on the path report; a `simulation` block on `/status`; each gap fact with
     `basis`, `method` and a band where approximate; `validatedAs` on build-SQL validation; and MCP
     `execute_query` returning `servedFrom` and a compact `path` (`servedBy`, `simulated`, first
     skipped reason).**
   - (b) Only `simulated: true` and the `/status` block, and the full path report on MCP.
10. **An estimate query that returns more than one row.**
    - (a) **A skill rule only.**
    - (b) Also an optional warning on the `execute_query` reply when the caller marks the query as an
      estimate.
11. **Where the validate-before-publish workflow lives.**
    - (a) **A section of `malloy-materialization`, entered from `malloy-modeling` and
      `malloy-publish`; the scaffolder writes no workflow entry.**
    - (b) The same, and the scaffolder also declares a `validate-materializations` package workflow.
12. **CLI "built but not served".**
    - (a) **Exit 2 when an item the run built answers `live`.**
    - (b) A new exit code 3.
13. **Dry run on a frozen server.**
    - (a) **A setting lets a frozen server answer `?dryRun=true`.**
    - (b) Keep refusing; the control plane dry-runs on an unfrozen worker.
