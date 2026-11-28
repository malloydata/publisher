# Materialization developer experience (design)

Status: design for review. Nothing here is implemented. Every new setting, contract value or
behaviour change is marked **[sign-off]** and collected in [Decisions for Kyle](#decisions-for-kyle)
at the end. The doc gives phases, dependencies and the critical path. It gives no effort or calendar
estimates.

Author-facing examples follow the authoring rule (#2065):

- `#(materialize)` for sources;
- `#@ persist` only for named queries and views;
- `#(rollup)` for metrics;
- never `#@ preaggregate`.

Citations are `file:line` against `origin/main` at `7d19e2288`. `server/...` is
`packages/server/src/...`, `mat/...` is `packages/server/src/service/materialization/...`, and
`cli/...` is `packages/cli/src/...`.

---

## The direction

**Local materialization dev ex means validating, not materializing.** Before publishing to Credible,
an author learns on their own machine four things about their materializations:

1. whether they are **valid**;
2. whether they **will build**;
3. whether they **will serve** the queries the author cares about;
4. whether they are **worth it**.

No table is written locally. No rows are pulled beyond the live queries an author already runs
while modeling. Pulling service data down to a laptop is a security and compliance problem, so a
design that copies data, even a sample, is out.

**One local Publisher, one workflow.** This is the local Publisher authors already run for modeling
and data apps: `npx @malloy-publisher/server` or a scaffolded workspace's `npm start`, in watch
mode, with the agent on MCP. Materialization adds steps inside the existing skills and workflow. It
is not a separate track, and it has no separate server or API.

- **An OSS author** uses direct warehouse connections, so the plan, the build SQL and its dry run
  are real.
- **A Credible author** uses `type: "publisher"` proxy connections that Credible's dev command sets
  up, so the plan is a prediction of what the host will do. The dev command also hands Publisher a
  read-only [host snapshot](#the-host-snapshot), which turns most of that prediction into a
  computation.

The four steps below build on each other:

| Step                                                              | Answers                       | Mechanism                                                                   |
| ----------------------------------------------------------------- | ----------------------------- | --------------------------------------------------------------------------- |
| [1. Valid](#step-1-valid)                                         | Does it load and plan?        | `--check` (#1934) and one per-source summary                                |
| [2. Simulated materialization](#step-2-simulated-materialization) | Will it build? Will it serve? | Plan, simulate the build, bind and serve through the real router            |
| [3. Worth it](#step-3-worth-it)                                   | Is it worth building?         | An `estimating` skill reference over `execute_query`, the catalog, dry runs |
| [4. Skills](#step-4-skills-land-with-2065-in-2039s-shape)         | How does an agent drive it?   | Skill content shipping with #2065, in the shape #2039 sets                  |

Ownership: Kyle builds the simulation mode (step 2) and the estimating reference (step 3).

### What this replaces

The previous draft of this doc proposed a local DuckDB destination (Phase 1a), a dev destination
override (Phase 1b) and a proxy passthrough that pulled each source's rows through `sqlQuery` into
that destination (Phase 2). All three are dropped: they wrote tables locally, and Phase 2 pulled
service rows down. Their decisions (old 1–6 and 9) are withdrawn. The authoring-journey items that
still hold are kept, revised, in [The authoring journey](#the-authoring-journey-what-remains).

---

## Step 1: Valid

**Finish #1934.** Kyle's draft adds `--check` (a launch setting: load every configured package into
an `EnvironmentStore` with no listener, from a fresh temporary root, print findings, exit 0/1/2) and
`GET /health/readiness?strict=true`. It is rebased onto main and finished as drafted, with one
addition: the materialization summary below appears in its output.

**One per-source summary function [sign-off].** Today what a source will do is spread over the
build plan's refusals, the serve verdicts (`mat/serve_verdicts.ts`) and the dry run's `servePath`
(`withCutoverPaths`, `mat/serve_verdicts.ts:624-697`). One pure function,
`materializationSummary(pkg)`, reads them and returns one row per materialized item (each
`#(materialize)` source, each `#@ persist` view or query, each `#(rollup)`):

| Field         | Values                                                                                         |
| ------------- | ---------------------------------------------------------------------------------------------- |
| `name`        | the source, view or rollup, as the author wrote it                                             |
| `tier`        | `database` or `storage`                                                                        |
| `destination` | the warehouse connection, or the storage destination's name                                    |
| `state`       | `built`, `awaiting_build`, `refused`, `simulated`                                              |
| `serves`      | `serves`, `live`, or `not_judged` (a refused item)                                             |
| `reason`      | the refusal or live reason's code, as the verdict carries it                                   |
| `fix`         | the first `fixes` entry, as a sentence                                                         |
| `facts`       | under simulation, the [gap-filling facts](#5-filling-what-a-simulation-cannot-see) with method |

It appears in three places, from the one function:

- `--check` prints one line per item after the package's findings. A `refused` item counts as an
  error when its annotation is invalid (it already fails the load, per the load-vs-refused policy)
  and as a warning when it is valid but unbuildable, so `--check-fail-on-warnings` makes it fail CI.
- `compile_model` at scope `package` returns it as `materialization`, over the on-disk tree with the
  optional replacement file. This answers "will it serve?" before a save. Today that scope reports
  refusals and unbuilt items only (`server/mcp/tools/compile_tool.ts:57`).
- `reload_package` returns it, and `get_status` returns its counts per package. Today
  `reload_package` returns only the package's `warnings` (`server/mcp/tools/reload_package_tool.ts:122-126`).

**One seam with #1577.** #1577 (compile-to-bundle) adds `--compile-package <dir> --bundle-out
<file>`, another launch mode that loads a package without serving it and exits. `--check` and
`--compile-package` should share one "load, report, exit" entry in `server.ts`, after settings load
and before any listener: one temporary-root setup, one config pin, one exit-code and signal path.
Whichever lands second refactors onto the first's seam **[sign-off]** on who lands first; the
recommendation is #1934, since it has no wire contract.

---

## Step 2: Simulated materialization

Simulation merges "will it build" and "will it be used" into one mode. It runs the real pipeline:
plan, then build up to the point of writing data, then bind and serve through the real router and
governor. The only thing it skips is the data.

### 1. Load and plan as normal, predicting the host

Under simulation a package loads and plans exactly as it does today. One thing changes, for a proxy
connection.

**Today.** A `storage=` source on a `publisher` connection is refused at the first eligibility
check: `assertStorageBuildReadsConnection` (`mat/plan/materialization_eligibility.ts:204-230`)
throws `storage_source_unsupported` with "the host builds it"
(`mat/domain/source_connection_type.ts:45-58`). Because it runs first
(`materialization_eligibility.ts:127`), the free-parameter, given-position, merge-key and gate
checks after it never run, and nor do the author-SQL, collation and join checks the plan runs
elsewhere. Every reason the host itself would refuse is hidden behind one that says nothing.

**Under simulation [sign-off].** A proxy source is planned as the host would plan it. That needs two
inputs:

- **The remote connection's type.** The proxy resolves its dialect at runtime
  (`server/service/dialects/publisher.ts:1-8`); the plan reads that resolved type in place of
  `publisher` for every connection-type decision (`connectionTypes` in `TierGateInputs`). The
  eligibility checks then run as on the host.
- **A host-destination descriptor** for each storage destination the package names: its type,
  its `destinationSchema`, and its collation behaviour. This is metadata only Credible holds. It
  arrives in the host snapshot below. Without one, a `storage=` proxy source keeps today's refusal,
  with the message extended to "run Credible's dev command to predict the host's plan".

Outside simulation nothing changes: a hosted worker still refuses, because there the host does build.

### 2. Simulate the build

The build pipeline runs up to execution and emits every artifact a real build produces except the
data:

| Artifact            | Where it comes from today                                                                                                                 |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| Build SQL           | `buildSQLOf` (`mat/plan/addressing.ts:232-238`), the string the CTAS wraps (`mat/run/database_build_strategy.ts:213`)                     |
| Table address, name | the plan's content address and readable name (`mat/plan/addressing.ts`, `mat/domain/table_name.ts`)                                       |
| Column schema       | the build query's compile: the plan's output columns, as `previewStorageBindings` already declares them (`mat/serve_verdicts.ts:705-725`) |
| Column contract     | catalog metadata through the contract writer (`mat/run/column_contract_capture.ts:125-230`); `compareFrom` lands with #2077               |
| Manifest entry      | the entry `ManifestCommitter` would commit (`mat/run/manifest_committer.ts:123`), marked `simulated: true`                                |

**Validated against the warehouse, metadata only.** Each build SQL is checked with the warehouse's
own planner:

- BigQuery: a dry-run job, which also returns exact bytes processed;
- Snowflake: `EXPLAIN`, which also returns partition and byte estimates;
- Postgres: `EXPLAIN` (no `ANALYZE`), which returns cost units.

This catches SQL, permission and dialect failures before publish. Nothing executes and no row moves.
A failure is a simulated build failure with the warehouse's message, coded as a real build failure
would be (`mat/run/build_failure_class.ts`). Through a proxy, the dry run goes over the gateway's
existing single-statement route, so the gateway must allow the dry-run and `EXPLAIN` forms
**[sign-off]** (a Credible ask).

### 3. Bind the simulated manifest and serve through the real router

The simulated manifest binds as a real one does (`mat/domain/binding.ts:55`, `makeSnapshot` at
`:234`, `pin` at `:331`). The served copy re-roots onto placeholder tables declared from the
simulated schemas. They are never created. This is what the dry run's preview already does:
`previewServedCopy` (`server/service/model.ts:3490-3533`) compiles a served copy over bindings
declared from the plan's output columns, with a compile-only destination config, and
`withCutoverPaths` (`mat/serve_verdicts.ts:624-697`) reads which sources it re-rooted.

Every query then runs the staged pipeline in `server/service/model_serving.ts` unchanged up to the
run:

1. **pin** (`:394-404`): the simulated snapshot;
2. **prepare** (`:461`): boundary, guards, filter injection, the caller's live compile;
3. **route** (`:622`): the legs over the simulated bindings, so the router picks the leg a
   materialized server would pick;
4. **govern** (`:684`): the authority, on the routed answer, so denials and the access record are
   the ones production would give;
5. **run** (`:927`): see below;
6. **report** (`:1212`): the path report, with `servedBy` naming the simulated table.

Every surface (`execute_query`, reports, data apps, the Console) gets the exact path report and
statuses a materialized server would return, plus one marker **[sign-off]**: `simulated: true` on
the path report's `servedBy`, on each simulated manifest entry and serve verdict, and a `simulation`
block on `GET /status` (whether it is on, which environments, whether a host snapshot is loaded and
its `takenAt`).

### 4. Rows come back live

Decided (option (a)): a query routed to a simulated table runs the caller's live compile, and the
answer carries the SQL that would have run on the table, as `path.servedBy.simulatedSql`
**[sign-off]**.

The run stage already has this shape. A stored read that fails is retried live
(`model_serving.ts:1018-1080`, `retryLive` at `:1098-1147`), governed to live's ceiling. Simulation
takes that branch by construction rather than by failure, with two differences: `servedFrom` stays
the routed answer's (marked simulated), not `live_fallback`, and no failure metric is recorded.

The answers are correct because served must equal live (the R4 invariant): a simulated answer is the
answer the table would give. Latency and cost are live's, so the path report labels them
`measuredOn: "live"` **[sign-off]**, and the skills never quote a simulated latency as the table's.

### 5. Filling what a simulation cannot see

A simulation cannot read a table that does not exist. It fills each gap from two metadata sources,
and labels each fact with its basis, method and band **[sign-off]**: `exact`, `predicted`, or
`not_knowable_locally`. Nothing is guessed silently.

- **The warehouse catalog**, read through the connection or the proxy. Metadata only.
- **The [host snapshot](#the-host-snapshot)**, a read-only file Credible's dev command hands to the
  local Publisher.

| Gap                          | How it is filled                                                                                                                                                                                                                                                                                                                                                                        | Basis                                        |
| ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------- |
| Stored types vs the source's | Run the destination's own type mapping statically over each simulated column: the rules the build and the storage-tier type check apply (`mat/stored_column_types.ts:116-160`, `storedTypeServesAs` and `storedColumnTypeMismatches`; `mat/domain/live_float4.ts:49`; `mat/domain/lossless_widening.ts:108`). A database-tier table in the same warehouse is identical by construction. | `predicted` (storage), `exact` (database)    |
| Collation                    | Source-side collations from the catalog, through the probes a build uses (`liveCollationsOf`, `mat/run/column_contract_capture.ts:303`; `mat/serve/collation/`). Destination behaviour from the snapshot's descriptor: DuckLake is binary, a database tier uses the warehouse's own. The existing collation judgement (`mat/domain/collation.ts`) runs over both.                       | `exact` given the descriptor                 |
| Row counts                   | Catalog table statistics for base tables (BigQuery `INFORMATION_SCHEMA.TABLE_STORAGE`, Snowflake `ROW_COUNT`, Postgres `reltuples`); count and approximate-distinct queries at the grain, run by the estimating skill; for a package already published, the snapshot manifest's `rowCount`.                                                                                             | `exact`, `predicted` with a band, per method |
| Build time, cost, limits     | Dry-run bytes times throughput calibrated from the snapshot's build records gives a time and cost band. Estimated rows times row width is checked against the snapshot's resource limits (for example the worker DuckDB bound); an overrun is a predicted refusal.                                                                                                                      | `predicted`                                  |
| Tables already on the host   | The snapshot's manifest, read as a reference only (below). It predicts reuse vs rebuild and address changes, the comparison `--plan-diff` makes (#2078), and supplies upstream contracts for chained builds, so a stale or unread contract (#2076, #2077) shows locally as "this deploy will rebuild X".                                                                                | `exact` against the snapshot's `takenAt`     |

**Without a snapshot** (OSS, direct connections): the first three rows still work from the catalog
alone, with the destination descriptor taken from the local `storageDestinations` config. Build time,
limits and host tables are `not_knowable_locally`, and say so.

**Reading a host manifest is not binding one.** The guard below refuses binding a manifest
(`manifestLocation`, a manifest PATCH). The snapshot's manifest entries are never bound and never
served from. They are read the way an instructed build reads its `referenceManifest`
(`referenceManifestToEntries`, `mat/run/manifest_committer.ts:669-700`; `ManifestReference`,
`api-doc.yaml:12087`): as upstream facts a plan compares against.

### The host snapshot

A new contract with Credible **[sign-off]**. One JSON file, written by Credible's dev command and
read by Publisher at startup and on an explicit reload. Fields:

| Field                                | Contents                                                                                                                                                                              |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `snapshotVersion`, `takenAt`, `host` | format version, when it was taken, an opaque host label                                                                                                                               |
| `destinations[]`                     | the host-destination descriptor: `name`, `type`, `destinationSchema`, `collation` (`binary` or `warehouse`), stored-type family                                                       |
| `limits`                             | resource limits a build is held to: worker DuckDB memory bound, maximum table bytes and rows, build timeout                                                                           |
| `packages[].manifest[]`              | the package's current host manifest entries in `ManifestReference` shape: address, `physicalTableName`, `schema`, `nativeSchema`, `contract` (with `producer`), `builtAt`, `rowCount` |
| `packages[].builds[]`                | recent build records per address: elapsed time, bytes scanned, bytes billed, engine                                                                                                   |

It holds no rows and no credentials. Delivered as a path in a launch setting (below), so Publisher
fetches nothing itself.

### 6. Watch mode, with no publish

Simulation is part of watch mode's recompile:

- It applies only to packages mounted in place by `--watch-env`: the author's working tree. A
  published version stays immutable and is planned as today, even on the same server.
- The author never publishes to the local Publisher.
- A save that compiles re-runs plan, simulated build and rebind, so every surface reflects the edit
  at once.
- A save that fails to compile keeps the previous simulation and marks the package `stale: true`, as
  watch mode already does for models (AGENTS.md section 6).

**Caching.** A warehouse call must not run on every save. Dry-run and `EXPLAIN` results and catalog
reads are cached in memory, keyed by build SQL text and table address. A save re-queries the
warehouse only for sources whose build SQL changed.

**Freshness.** A watch save reuses the warehouse columns it already has; only a reload reads them
again (AGENTS.md section 6, line 240). So a warehouse schema change needs an explicit
`reload_package`, which also clears the cache's catalog-derived facts (collations, statistics) and
re-reads the host snapshot. The skills say this.

**Startup.** Watch mode is a launch setting (`watchEnvironments`, `--watch-env`,
`server/settings/registry/launch.ts:59-68`). The in-place mount is made on the first boot over empty
storage or on a boot with `--init`; a package earlier published without watch mode needs `--watch-env
<env> --init` once to be re-mounted (AGENTS.md section 6, line 253). A scaffolded workspace's `npm
start` already runs in watch mode, so the common path needs nothing new.

### 7. The guard

Simulation is a local launch mode only, never on a hosted worker, and it writes nothing.

**Setting [sign-off].** Proposed key `simulateMaterialization`: variable
`PUBLISHER_SIMULATE_MATERIALIZATION`, flags `--simulate-materialization` and
`--no-simulate-materialization`, boolean, default `false`. It is a variable and a flag only, never a
`publisher.config.json` key, so a config file that travels to a hosted cell can never carry it. Today
`kind: "launch"` means "decides which file is read"; either widen that or add a `fileForbidden`
property **[sign-off]**. A second setting, `hostSnapshot` (`PUBLISHER_HOST_SNAPSHOT`,
`--host-snapshot <path>`), names the snapshot file; it takes a value, so it joins `SERVER_VALUE_FLAGS`
in `packages/create-malloy-package/src/scaffold.ts`. Both regenerate the settings reference.

A scaffolded workspace could turn simulation on by default in its `npm start` **[sign-off]**; the
recommendation is yes, since it writes nothing and only acts on watched packages.

**Refusals.**

- Startup prints `PUBLISHER_INIT_FAILED` and exits non-zero when simulation is on and `frozenConfig`
  is on (`server/settings/registry/server.ts:11`), or `watchEnvironments` is empty.
- A watched package whose `publisher.json` declares a `manifestLocation` fails to load, code
  `simulation-manifest-bound` in `loadErrors`.
- `PATCH …/packages/{pkg}` binding a manifest, `POST …/materializations` with `buildInstructions`
  (`server/controller/materialization.controller.ts:200-240`), and any `POST …/materializations` on
  a watched package answer 409 `SIMULATION_ACTIVE` **[sign-off]**.
- Simulation writes nothing: no table, no manifest commit, no `table-kept` drop, no ledger entry. The
  build session is never opened.

The old draft's loopback-bind check is dropped: with nothing written and no rows pulled, a Docker
developer binding `0.0.0.0` gains nothing worth refusing.

### Why this beats a separate dry-run or what-if API

- **It is the real serving code, so it cannot drift.** The router, governor and path report that
  answer a simulated query are the ones that answer a materialized one. A parallel what-if route
  must re-implement routing and will drift from it.
- **Every surface shows it for free.** `execute_query`, reports, data apps and the Console already
  render the path report and `/status`. A new API reaches only the clients that learn it.
- **Skills read the same fields as in production.** The "why does this answer live" ladder reads
  `servedBy`, `notServedIn` and the verdict's reason, simulated or not. An agent learns one
  vocabulary.

#1611 (Kyle's parked what-if over v1) proved the core: routing over placeholder tables, with tests
comparing each prediction against a real build's path report (`what_if.integration.spec.ts`,
`r4/what_if.component.spec.ts`). Its core, `routeWithoutRunning` and binding declared from Malloy
types, is rewritten into this mode; its v0 route is dropped. #1611 closes when this lands.

---

## Step 3: Worth it

**An `estimating` skill reference, and no new MCP tools.** With the right skill the agent can
estimate. It uses:

- `execute_query` for aggregate queries: counts, approximate distinct counts at a grain, and one scan
  with many filtered `count()`s rather than one query per filter. No `count(distinct)` on a first
  pass.
- Catalog metadata, read through the connection.
- The simulation's dry-run bytes and its path reports for the queries the author cares about.

**The tradeoff table.** Before proposing any annotation, the agent shows one row per candidate shape:

| Column               | Meaning                                                    |
| -------------------- | ---------------------------------------------------------- |
| Shapes served        | which of the author's queries the path report routes to it |
| Rows                 | estimated table rows                                       |
| Size                 | rows × width                                               |
| Fan-out              | pair count over parent rows, per inlined `join_many`       |
| Rollup reduction     | base rows over rollup rows                                 |
| Build cost × cadence | dry-run bytes per build, times builds per day              |
| Savings × frequency  | bytes saved per query, times queries per day               |

Each number carries its method and error band (#1599's rule: method and band on every estimate,
`method` an open string). Nothing is applied without the author's approval.

**Thresholds** come from `docs/materialization-v2-plan.md:1449-1455`: flag fan-out above 10, a rollup
that cuts rows by less than 10×, a table above a size the author sets, and an extension that keeps
most of its parent's rows. Offer the cheaper shapes first: a reference join, a child-grain source, a
selective extension, a domain rollup, incremental refresh.

**From #945** (Girish's inventory and design skills), kept:

- **The narrow-table safety rule.** A narrow table can back a source only when the source statically
  pins everything the table narrows on; a caller-varied filter otherwise returns empty, not slow.
- **The measure-first method.** Per-entity rows against the population ratio, the selectivity of each
  hard-coded filter, then a grain census and a fan-out census.
- **The honesty rules.** Label catalog facts apart from counted ones, list what could not be
  measured and why, and record predicted against actual once a build exists.

Dropped: its v1 `#@ persist` tag placement and its hand-built throwaway probe package. #945 closes
once this lands.

**Rules the skill states:**

- Aggregates and metadata only, never rows. An estimate query that returns more than one row is a
  smell; whether Publisher should warn on one is open **[sign-off]**.
- `conn.sql()` and table functions (for example BigQuery job history) are unreachable through a
  proxy, so build cost comes from dry runs, not query history.

#1599 (row-count estimates, parked) is superseded by this approach and closes; its method-and-band
rule carries over.

---

## Step 4: Skills land with #2065, in #2039's shape

#2065 (held) carries the authoring rule. The dev-ex skill content ships with it, in the same PR or
stacked directly on it, so no skill teaches a spelling the rule forbids.

**The shape #2039 sets.** A skill is its whole directory (`SKILL.md` plus its files, curated by
`.skillignore`); a package declares named skill sets and workflows, a workflow being instructions plus
the sets it uses; Publisher serves definitions and runs nothing. So:

- The content goes into the existing bundled skill directories. `estimating.md` is a file of
  `skills/malloy-materialization/`, not a new skill. No new bundled skill name is added, since #2039
  makes each new bundled name a breaking change.
- The **validate-before-publish workflow** is a section of `malloy-materialization/SKILL.md`, entered
  from the steps the common skills already have: `malloy-modeling` routes to it after a model
  works, and `malloy-publish` runs it before publishing.
- A package that wants it as a named, runnable job declares a `workflows` entry whose instructions
  follow that section, using its `default` set. Whether the scaffolder writes that entry is
  **[sign-off]**.

**The workflow:**

1. `--check`, or `compile_model` at scope `package`: read the summary; fix every refusal.
2. With simulation on, save; read each item's `state` and `facts`.
3. Run the queries the author cares about; read each path report (`servedBy`, `simulated`, the first
   skipped candidate's reason).
4. Estimate, and show the tradeoff table.
5. Get approval.
6. Annotate, save, and re-read steps 2–3.

**Content, in `skills/`:**

- `malloy-materialization/reference/estimating.md`: step 3.
- `malloy-materialization/SKILL.md`: the workflow above; the "why does this answer live" ladder,
  each rung with the field to read and the fix (`refused` with its `refusedSources` record,
  `awaiting_build`, `served_copy` with its `notServedIn` reasons, `upstream_table_unusable`,
  `upstream_contract_unread` (#2077), collation refusals, `storage_source_unsupported` and what
  simulation shows instead); one line on the `#@ preaggregate` synonym (#2069): it is read as
  `#(rollup)` and warns, so write `#(rollup)`.
- `malloy-materialization/reference/chaining.md`: the named-base rule as the remedy for the string-read
  refusal, until the planner follows reads through inline extends.
- `malloy-materialization/reference/storage.md`: collation, meaning the destination's byte-exact
  compare and what it means for an upstream's string columns.
- One-line pointers: `malloy-model` ("to make a source fast, read `malloy-materialization`; a
  materialized source can still answer live, and its summary says why"), `malloy-modeling` (routing
  only), and `malloy-source-unreachable` (a source that answers slowly is not unreachable; tell
  "Access denied" apart from `INHERITED_FILTER_UNVERIFIED` (#2070) and an `#(authorize)` denial).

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

Why: the build runs in the destination, which compares strings byte for byte. Publisher checks that
each string the downstream groups, orders or filters compares there as it does live, and it can
follow that string only to a named stored upstream.

Every skills change regenerates the MCP skills bundle and `server/mcp/testdata/tools_list.golden.json`.

---

## The authoring journey: what remains

The items from the previous draft's journey that still apply, revised for this direction.

| Item                                                                                                                                                                                                                                                                                 | Status in this design                                                                                                 |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------- |
| Verdicts in `compile_model` and `reload_package`                                                                                                                                                                                                                                     | Now the step 1 summary                                                                                                |
| **`servedFrom` and a compact `path` in MCP `execute_query` [sign-off]**: `servedBy` (tier and table, or `live`, plus `simulated`) and, for a live answer, the first skipped candidate's reason. Nothing in `server/mcp/` returns either today.                                       | Needed by step 2: without it, an agent cannot see a simulation's answer                                               |
| **Refusal messages name what, why and what to do.** Replace "its string reads were not recorded" (`mat/domain/string_reads.ts:99`) with one naming the downstream, the upstream and the named-base remedy; collation refusals (`:116-121`) name the upstream source and destination. | Unchanged; #2073 adds join-key collation judging                                                                      |
| **`not_rerooted` as a defect signal**: count it, log it at WARN, and a conservation test that every bound materialized source gets `serves` or a named reason.                                                                                                                       | Unchanged; simulation makes it reachable locally                                                                      |
| **CLI per-source output [sign-off]**: after `malloy-pub materialize --wait`, print the summary, one line per item. `--source <name>` (repeatable, sent as `sourceNames`).                                                                                                            | Hosted builds only; the CLI sends only `forceRefresh` and `reseed` today (`cli/commands/materializations.ts:113-119`) |
| **Exit codes** (old decision 8): exit 2 when any item the run built answers `live`, widening exit 2 from "manifest not loaded" (`cli/commands/materializations.ts:150-162`).                                                                                                         | Unchanged                                                                                                             |
| `--wait` default timeout raised from 120 s (`cli/commands/materializations.ts:138`) to 900 s                                                                                                                                                                                         | Unchanged                                                                                                             |
| **Dry run on a frozen server** (old decision 7): a frozen config refuses `?dryRun=true` (`api-doc.yaml:1516-1518`). A setting lets a frozen hosted worker answer it.                                                                                                                 | Still applies to the hosted publish path; independent of simulation                                                   |
| An MCP build tool                                                                                                                                                                                                                                                                    | Dropped: nothing builds locally                                                                                       |

---

## Later, out of scope

**`compare` (T6).** After a table has been built and served for a while, `compare` splits the
workload log at the moment the table started serving, and compares each query shape before and after
(hit rate, bytes, latency) against the table's build cost. It answers "did it pay?" and calibrates
the estimating skill's predictions against actuals. It is hosted and post-publish, reading Credible's
workload log, so it is not part of this plan. #1607 (table stats) stays parked until `compare` is
picked up.

---

## Phasing and critical path

```
#1934 rebased + summary fn ──> summary in compile_model / reload_package / get_status ──┐
        (shares seam with #1577)                                                         │
                                                                                         ├─> simulation mode ──> skills with #2065
execute_query servedFrom + compact path ─────────────────────────────────────────────────┤   (watch mode,        (estimating.md,
                                                                                         │    guard, cache)       workflow, ladder)
host snapshot contract + gateway dry-run forms (Credible) ──> predict-the-host planning ─┘
```

- **Critical path:** the summary function, then simulation mode (plan, simulated build, bind, live
  rows, watch-mode recompile, guard), then the skills.
- Simulation over direct connections (OSS) needs neither the snapshot nor any Credible change. It
  ships first.
- Predict-the-host planning and the gap rows that read the snapshot depend on the snapshot contract
  and the gateway allowing dry-run forms.
- `execute_query`'s `servedFrom` lands before simulation, so an agent can see simulated answers on
  day one.
- The skills content lands with #2065; the estimating reference and workflow sections can merge once
  simulation's fields exist, or earlier with the workflow's simulation steps marked "when available".
- Refusal-message and `not_rerooted` work have no dependency and can land any time.

---

## Decisions for Kyle

Each decision lists its options. The recommendation is in bold.

1. **The per-source summary.**
   - (a) **One function, `materializationSummary`, with the fields above, in `--check`,
     `compile_model` (package scope), `reload_package`, and counts in `get_status`.**
   - (b) Only in `--check` and `reload_package`.
2. **The `--check` / `--compile-package` seam.**
   - (a) **#1934 lands first and owns the "load, report, exit" seam; #1577 rebases onto it.**
   - (b) #1577 first.
   - (c) Two separate entries.
3. **Proxy sources under simulation.**
   - (a) **Plan as the host would, using the resolved remote type and the snapshot's descriptor;
     keep today's refusal when no descriptor is loaded.**
   - (b) Keep the single `storage_source_unsupported` refusal everywhere.
4. **The host snapshot contract** (fields above).
   - (a) **One JSON file written by Credible's dev command, named by a `hostSnapshot` launch setting,
     read at startup and on reload; manifest entries in the existing `ManifestReference` shape.**
   - (b) A Publisher route the dev command POSTs the snapshot to.
   - (c) Publisher fetches it from a host URL with the proxy's token.
5. **The simulation setting.**
   - (a) **Key `simulateMaterialization` (`PUBLISHER_SIMULATE_MATERIALIZATION`,
     `--simulate-materialization`), variable and flag only, by a new `fileForbidden` property.**
   - (b) The same key, filed under `kind: "launch"`, widening its meaning.
   - (c) Simulation implied by `--watch-env`, with no setting.
6. **Scaffolded workspaces.**
   - (a) **`npm start` turns simulation on.**
   - (b) Off; the author opts in.
7. **The guard's codes.**
   - (a) **Load error `simulation-manifest-bound`; 409 `SIMULATION_ACTIVE` for a manifest PATCH,
     `buildInstructions`, and any build request on a watched package; startup refuses with
     `frozenConfig` or no watched environment. No loopback-bind check.**
   - (b) The same, plus the loopback-bind check.
8. **The simulated marker.**
   - (a) **`simulated: true` on `path.servedBy`, on simulated manifest entries and verdicts, plus
     `simulatedSql` and `measuredOn: "live"` on the path report, and a `simulation` block on
     `/status`.**
   - (b) Only the `/status` block.
9. **Labelling simulated facts.**
   - (a) **Every gap-filling fact carries `basis` (`exact`, `predicted`, `not_knowable_locally`),
     `method` (an open string) and a band.**
   - (b) A single `predicted` flag per item.
10. **Warehouse validation of build SQL.**
    - (a) **Dry run / `EXPLAIN` for every source whose build SQL changed, cached by SQL text and
      address; the gateway allows those forms through the proxy.**
    - (b) Only on an explicit reload.
    - (c) None; plan-level checks only.
11. **An estimate query that returns more than one row.**
    - (a) **A skill rule only.**
    - (b) Also an optional warning on the `execute_query` reply when a caller marks the query as an
      estimate.
12. **Where the validate-before-publish workflow lives.**
    - (a) **A section of the bundled `malloy-materialization` skill, entered from `malloy-modeling`
      and `malloy-publish`; no new bundled skill name, and the scaffolder writes no workflow entry.**
    - (b) The same, and the scaffolder also declares a `validate-materializations` package workflow.
13. **MCP `execute_query` path fields.**
    - (a) **`servedFrom` and a compact `path` (`servedBy`, `simulated`, first skipped reason).**
    - (b) The full path report.
14. **CLI "built but not served"** (old decision 8).
    - (a) **Exit 2 when any item the run built answers `live`.**
    - (b) A new exit code 3.
15. **Dry run on a frozen server** (old decision 7).
    - (a) **A setting lets a frozen server answer `?dryRun=true`.**
    - (b) Keep refusing; the control plane dry-runs on an unfrozen worker.
