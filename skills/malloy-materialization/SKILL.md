---
name: malloy-materialization
description: Add, confirm and debug materializations in a Malloy package - `#(materialize)` an expensive source so queries read a pre-built table, in the source's own warehouse or in a storage destination, and `#(rollup)` a measure to a coarse grain. Read this whenever the user wants to materialize a source, speed up a slow source, roll up a measure, build one stored source over another, persist a view or named query, estimate whether a materialization is worth it, validate materializations locally before publishing, tune what to materialize, or asks why a materialized source isn't building or isn't being read.
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Materialization

Materialize an expensive source once so queries read a **pre-built table** instead of recomputing it every time. You tag a source `#(materialize)`, a materialization run builds it into a physical table, and queries against it are answered from that table through the model's **served copy**: your own files, with the source re-rooted on its table under the same name.

> **The #1 gotcha, up front:** if a materialized source isn't serving, it is almost always one of four things - no build ever ran (a standalone Publisher does not build on publish, and a local server in simulation never builds - see **Building and refreshing**), a build ran and failed or lost that one source (a run can finish ready with `failures`; read them), the source was refused at plan (a `materialize-not-built` warning says why), or the served copy cannot answer from the table (a `served-copy-not-served` warning). Jump to **Why does this answer live?**

> **Before any annotation, estimate.** Whether to materialize, and what, is decided from measured aggregates and a tradeoff table the user approves (`reference/estimating.md`), and validated on the local server before publishing (**Validate before publish**). Tune with annotations on the model as it is; change its shape only as a last resort, one approved diff at a time.

This file is the core. The details live beside it, one topic per file, and each is a prompt of its own:

- `reference/estimating.md` - before annotating: whether a materialization is worth it and which one, measured with aggregates and metadata only, shown as a tradeoff table, and approved before anything is applied.
- `reference/annotation.md` - the `#(materialize)` tag: the name rules, identity and reuse, readers of a materialized source, persisted views and named queries, and every key with where it is explained.
- `reference/policy.md` - the `publisher.json` block: `scope`, `queryMetadata`, and where the rules are enforced.
- `reference/storage.md` - building into a **storage destination** (`storage=`), where a given may sit, which sources that tier refuses, how a stored table is served, and rollups.
- `reference/chaining.md` - one stored source built **over another stored source**: what makes it build over the parent's table, why one that cannot is refused rather than recomputed from the warehouse, and how to read what happened.
- `reference/refresh.md` - keeping a table current: `freshness`, `schedule`, and `refresh="incremental"`.
- `reference/access-filter.md` - materializing a `#(access_filter)`-gated source, and the bound on a stale access decision.
- `reference/tuning.md` - after building: reading the materialization history to decide what to materialize, stop materializing, or reschedule (recommendations only).

## Which annotation to write

| To store | Write |
|---|---|
| a source, in its own warehouse | `#(materialize)`, or `#(materialize) name="schema.table"` to name and place the table |
| a source, in a storage destination | `#(materialize) storage="lake"` |
| a measure rolled up to a coarse grain | `#(rollup) grain=["a", "b"]` on the measure, one line per grain |
| a view's result | `#@ persist` on the `view:` |
| a named query's result | `#@ persist` on the top-level `query:` |
| nothing, for one reader of a materialized source | `#@ -persist` on that reader |

```malloy
// Annotations on sources the model already declares: no new source, no reshaping.
#(materialize) name="orders_store" storage="lake"
source: orders is orders_base extend {
  measure: order_count is count()
}

source: sales is orders_base extend {
  #(rollup) grain=["category"]
  #(rollup) grain=["category", "region"]
  measure: revenue is amount.sum()
}
```

`#@ persist` belongs on views and named queries only; never put it on a source. `#(materialize)`, `#(rollup)` and the storage tier are always read: there is no server switch to turn on. Write `#(rollup)`, never `#@ preaggregate`: the legacy line is read as a `#(rollup)` synonym and warns (`deprecated-preaggregate-annotation`).

<!-- PENDING: `materialize.enabled` (PUBLISHER_MATERIALIZE), `persist.storageMode` (PERSIST_STORAGE_MODE) and `persist.collisionEnforcementEnabled` (PERSIST_COLLISION_ENFORCE) are removed in this release, `materialize.gatedSources` is hardcoded off until its security review, and `#@ preaggregate` becomes a warning synonym of `#(rollup)` with the persist flip (#2085). Until they merge, a server can still have any of those switches set otherwise. -->

What to know about `#(materialize)`:

- **It stores the source as written** - every dimension (computed, private and internal ones too) with its `where:` applied, not a query's output - so a plain `extend` over a table is fine and needs no `-> { select: * }`, and no `##!` flag is needed in its file. Keys are closed: `name`, `storage`, `refresh`, `watermark`, `merge_key`, `lookback`, `freshness.*`, `queryMetadata.*`, `inline`. Any other key fails the publish and the load (`materialize-unknown-key`; the retired `partition=` is `materialize-retired-key`).
- **A base's measures, views and joins are carried** when the base is named by its own name, in the source's file or a file it imports: the served copy writes the base's `extend` block again over the table, and every file that imports the source reads the table. A source the base's block reads that the source's file cannot see (a join to a source the base's file imports) is imported into the served copy for it. It cannot when the base comes in under another name (`import { o is orders } from ...`), or the source's file declares or imports a different source under a name the block reads: then the source is built but answered live, `served-copy-not-served` ("This source inherits fields ..."), serve verdict `live` / `served_copy`. First try what changes no shape: import the base under its own name, or leave the source unmaterialized. Renaming the clashing source, building over a different base, or rewriting the source as a query shape (`orders -> { select: * } extend { ... }`, with the measures declared after it) changes the model's shape: each is a tier-2 change (`reference/estimating.md`), shown as its own diff and approved on its own.
- **An extension that declares its own `#(materialize)` gets its own table**, built over its parent's table rather than recomputing the chain; one that declares none reads its parent's table (`reference/chaining.md`).
- **Joins are references by default.** `inline=["j"]` stores a join_one as `j__<field>` columns, or a join_many as a pair table; an incremental pair table names a watermark on each side, `watermark=["updated_at", "j.updated_at"]`.
- **A given-reading `where:` must sit on the materialized source itself.** Its own term is left out of the build and applied per caller at read; one inherited from a base refuses the source (`materialize-not-built`) and it answers live (`reference/storage.md`).
- **A source with a row-level gate of its own** (`#(authorize)`, `#(access_filter)`) is built and served past that gate on either tier, database or `storage=`: the table holds every caller's rows and the gate is re-applied on every read. A `storage=` table puts those rows, ungated, in the destination, where anyone with direct access to it can read them; say so when you materialize a gated source there. A row filter it inherits, a gate reached through a join, or a gate over a source whose build reads a given is refused on both tiers (`reference/access-filter.md`).
- **On BigQuery a database table needs a dataset**: a database `#(materialize)` with no dataset-qualified `name=`, or a rollup whose `name=` (or its base's) gives none, is refused at plan (`needs_qualified_name`) and serves live.
- **The table's name.** Without `name=`, a table takes a readable name, `<package>__<file>__<source>__p<8 hex>`. An unversioned or `scope: "package"` package writes `name=` exactly as given; under `scope: "version"` a `name=` sets the start of the table's name, schema or dataset included, and the version and a hash follow it (`analytics.summary_t__v1_2_0__p<hash>`). No view is ever made at `name=`.

**A chain migrates root-first.** Code written with v1 `#@ persist` on a source still loads and serves, but do not extend it with v2: `#(materialize)` on an extension of a `#@ persist` source (one that inherits the tag) is refused, reason `inherited_persist`, and answers live, because the extension already is its base's table. Move the base to `#(materialize)` first, then its extensions. When asked to move such code, follow `docs/materialization-migration.md` in the Publisher repository: a dry-run publish (`POST .../packages?dryRun=true`) to read the warnings and serve verdicts, a build (every migrated source rebuilds once, because its content address moves), then the path report and a served-versus-live comparison. Keep the v1 source's `name=` when you move it, so an unversioned or `scope: "package"` package's table stays at that name. The legacy `#@ preaggregate` on a measure becomes `#(rollup)`, with its comma-separated `grain="a, b"` written as a list.

## The recipe (get this right and it just works)

1. **`#(materialize)` on the source**, with values quoted:
   ```malloy
   #(materialize) name="my_dataset.my_table"
   source: my_rollup is some_source -> { group_by: ...; aggregate: ... }
   ```
   - **Any source shape builds**: a table with an `extend`, a query source, a `conn.sql("...")`.
   - **Quote the name, once.** A name quoted *inside* the quotes (`name="\"My Table\""`) fails the load, as not a plain identifier path. Publisher quotes each segment itself, so mixed case and reserved words need no extra quoting. The target's container must already exist and be writable by the connection.
   - **The name is not the identity.** A materialized source is identified by a content address of its connection and its build, so a rebuild with unchanged logic reuses the table. An `extend` that declares no `#(materialize)` of its own reads the same table and is not a second build target.
   - **A `name=` is one table on its schema, whichever package asks.** A `name=` is used as written and marked as its package's; if another package already holds it, that source's build is refused (`table-owned-elsewhere` in the run's failures) and it answers live. Give it a different `name=`. Two sources of one package on one `name=` fail the load (`materialization-table-collision`).

   The name rules, `#@ -persist`, persisted views and queries, and every key (`storage=`, `refresh=`, `freshness.*`, `queryMetadata.*`, `inline=`) are in `reference/annotation.md`.

2. **Package materialization policy in `publisher.json`** (all optional):
   ```jsonc
   {
     "name": "my-package",
     "queryMetadata": { "team": "finance" },   // root level: tags every statement a build OR a query issues
     "materialization": {
       "scope": "package",                      // default; "version" = each published version owns its own tables
       "freshness": { "window": "24h", "fallback": "live" }
     }
   }
   ```
   - **`scope`** is a package-level contract about sharing tables across versions; on a standalone server it changes nothing except gating `schedule` and how `name=` is read. Its deprecated root-level home still works, but the two homes disagreeing **fails the load**.
   - **`freshness`** bounds how old a served table may be, the same way on every mechanism (rollups included) and in both deployments: a standalone run stamps the window on the tables it builds and rebuilds one past it on its next run; a **hosted control plane** stamps its own manifest and schedules refreshes to meet it. `fail` behaves like `live` today; only `stale_ok` keeps serving a stale table.
   - **`queryMetadata`** tags every build statement and every query for the backend's cost attribution. Root level; the home inside `materialization` is deprecated. Observability only.
   - **`schedule`** is a 5-field UTC cron that **requires `scope: "version"`** and **excludes `freshness`**; it fires only on a standalone server whose scheduler is enabled.

   The coherence rules are rejected at publish and at a policy edit, warned at load, and skipped by the scheduler. `reference/policy.md` has `scope` and `queryMetadata` in full; `reference/refresh.md` has `freshness` and `schedule`.

3. **Validate, then build and confirm.** Locally, run **Validate before publish** (below): it plans, simulates the build and routes your queries with no table written. A dry-run publish (`POST .../packages?dryRun=true`) shows each source's serve verdict and any warning on a server that is not simulating. Then build where builds run (below) and confirm (**Confirming it worked**).

## Validate before publish (the local workflow)

Run this once a model works, before the package goes to be published. The modeling workflow hands off to it, and the publish workflow runs it. It answers four questions locally, with no table written: is each materialization **valid**, **will it build**, **will it serve** the queries the author cares about, and is it **worth it**.

<!-- PENDING: simulation mode (`materialize.simulate`, which refuses every build on the server), `mode: "simulated"`, predicted facts (key uniqueness and the rest), and the `tableSql` / `measuredOn` path-report fields are not merged; this skill must merge with or after them. The materialization summary and its `mode` (`local` / `published`) are merged. -->

**Where it runs: the local Publisher in watch mode**, the same server used for modeling and data apps (a scaffolded workspace's `npm start`, or a server started with `--watch-env <env>`), with the agent on its tools. A package published before watch mode needs `--watch-env <env> --init` once.

**Simulation** is the server setting `materialize.simulate` (`PUBLISHER_MATERIALIZE_SIMULATE=true`, or `--materialize-simulate`; a variable or flag only, never a config-file key). **It is on by default in a scaffolded workspace's `npm start`**, and off otherwise. With it on, every save that compiles plans each materialization, simulates its build (the build SQL, the table's address and name, its column types and contract, the manifest entry with `mode: "simulated"`), binds placeholder tables, and routes every query through the real router. It writes nothing on any path: no table, no manifest, no drop. A query the router sends to a simulated table gets its rows from live, and its path report says so: `servedBy` names the table that would have answered, `servedBy.mode` is `simulated`, `servedBy.tableSql` is the SQL that would have read it, and `measuredOn` is `live`. Never quote a simulated answer's latency or cost as the table's.

The steps, in order:

1. **Check.** Compile the package at package scope (`POST …/models/{path}/compile` with `"scope": "package"`, or your host's compile tool at that scope) and read its `materializationSummary` (`serves` is `not_judged` there: a compile binds nothing). An invalid annotation fails the load: fix what it names. A valid one Publisher cannot build is `refused` or `not_buildable`, with a `reason` and `fixes`: work it with **Why does this answer live?** below, or accept it.
2. **Simulate.** Save. Watch mode recompiles and re-runs the plan, the simulated build and the bind. Read each item's row in the `materializationSummary` on the reload response (the package status carries a digest of counts and the items not served): `state` (`built`, `awaiting_build`, `not_buildable`, `refused`, `failed`; a simulated build reports `built` with `mode: "simulated"`, so `built` alone never means a table exists), `serves` (`serves`, `after_build`, `live`, or `not_judged` for a refused item), `reason`, `message`, `fixes`, and `facts`. Each fact carries a `basis`: `exact`, `predicted`, or `not_knowable_locally`. A `not_knowable_locally` fact is unknown, not fine; carry it into the tradeoff table as not measured. A save that fails to compile keeps the previous simulation and marks the package `stale: true`.
3. **Read the paths.** Run the author's own queries (their reports' tiles, their app's queries, the questions they named) with `execute_query`, and read each path report: which table would answer (`servedBy`), and for a live answer, the first candidate the router skipped and its `reason`.
4. **Estimate and show the tradeoff table** (`reference/estimating.md`), from aggregates and metadata only.
5. **Get approval.** The annotations on the existing shape are approved **as a set**. Each shape change (a new or split source, an extracted base, restructured joins, a moved field) is approved **on its own, with its diff**, and only after the annotations are shown not to suffice.
6. **Annotate.** Apply exactly what was approved, save, and read the summary and the path reports again.

**What simulation cannot settle.** The build SQL is compiled and planned, never run, so it is `unvalidated` until a real build: a warehouse permission, a dialect gap or a statement limit first shows there. Freshness on the host and build limits are `not_knowable_locally`. Key uniqueness (behind an inlined `join_many` and key-dependent rollups) is `predicted`, from one aggregate per key comparing its row count with its distinct count; a real build confirms it. Metadata is cached per table, so only a package reload sees a warehouse schema or permission change.

**A real local build** means restarting the server with `--no-materialize-simulate` (or `PUBLISHER_MATERIALIZE_SIMULATE=false`): its builds then run for real and report `mode: "local"`. Under simulation, a build request (`malloy-pub materialize`, `POST …/materializations`), a run delete, a table drop and a manifest binding all answer **409 `SIMULATION_ACTIVE`**, and the scheduler does not start. A server cannot start with simulation on under a frozen config or with no watched environment, and a watched package whose `publisher.json` declares a `manifestLocation` still loads but serves live, with a `simulation-manifest-bound` warning.

**Over a proxy connection** (`type: "publisher"`, forwarding to another Publisher), the plan is a prediction of the remote host: it is planned from the remote dialect, and from a storage destination the proxy declares, if one matches `storage=`. What the local server cannot see (the host's same-catalog and managed verdicts, a destination with no matching proxy) is `not_knowable_locally`, and the rest is still predicted. There are no host settings to match: the one planning setting left, `persist.addressIncludesDestination`, is read locally (a remote host may pin it).

## Building and refreshing (standalone vs. hosted)

A `#(materialize)` tag declares *what* to materialize; it does not by itself build anything.

- **Standalone Publisher:** publishing or loading a package only computes its build plan - **no table is built until a materialization run executes.** Trigger one explicitly (`malloy-pub materialize --environment <env> --package <pkg> --wait`, or the materialization API) - but **a server in simulation answers that with 409 `SIMULATION_ACTIVE`**, and simulation is on by default in a scaffolded workspace's `npm start`: restart it with `--no-materialize-simulate` for a real local build (**Validate before publish**). Or turn on the opt-in local scheduler (off unless `PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER` is set) to fire the package's `schedule` cron. Refresh is a re-run or that cron; `freshness` is not a refresh trigger here, so a freshness-only standalone package builds once and is not auto-refreshed. Two flags to know: `--force-refresh` builds every source even when its content address is unchanged (which is what every scheduler fire does), and `--reseed` is the only thing that rebuilds an incremental source from scratch. `--wait` gives up after **120 s by default** (`--timeout <s>`) and exits non-zero while the build keeps running; `malloy-pub get materialization <id>` then shows where it got to.
- **Hosted (control-plane) deployment:** the build runs automatically on publish, best-effort - a build failure does **not** fail the publish (which is why a broken materialization can look like a silent no-op), and the control plane drives refresh to meet the `freshness` objective.

Two mechanics either way. **One build at a time per package**: a second run requested while one is active is rejected with a 409 conflict rather than queued, and the scheduler skips a fire while a run is active. **A build can be partial**: `sourceNames` on the request builds only the sources it names and leaves the others exactly as they were (live if never built), which is how to add one source to a package without rebuilding the rest.

Either way, a successful publish alone does not prove a table exists - confirm the build separately.

## Confirming it worked

A green run is not proof, and neither is a fast query (on small data a live recompute is fast too). Check what the server says it serves:

1. **The run lists your source, and did not lose it.** A run's detail (`malloy-pub get materialization <id> --environment <env> --package <pkg>`) carries `manifest.entries`, a map keyed by `sourceEntityId` whose values name each built or reused source (`sourceName`) and its physical table. A run can finish `MANIFEST_FILE_READY` having built nothing (every source carried forward unchanged) **or having lost a source**: a source that failed is absent from `entries` and present in `manifest.failures` with its error, and a source the eligibility gate refused is in `metadata.refusedSources`, while the run still reads ready. `metadata.sourcesBuilt` / `sourcesReused` / `sourcesFailed` / `sourcesRefused` are the counts. For a source built over another stored source, the entry's `upstreamReuse` says whether it read the parent's table (`reused`) or recomputed it (`recomputed`, with `upstreamRecomputeReason`) - see `reference/chaining.md`.
2. **The source's serve verdict reads `serves`.** The package's serving state, `GET /api/v0/environments/{env}/packages/{pkg}/status`, lists `serveVerdicts`. `live` with reason `served_copy` means the table is built but no query will read it; its `notServedIn` names each model and its reasons, the same as the package's `served-copy-not-served` warnings. Read `notServedIn` on a `serves` verdict too: it names a model that answers the source live while another serves it.
3. **The query names the table.** Every query result carries a path report, `path`. An answer from a `#(materialize)` table reads `servedBy.kind: "materialized"` with `via: "served_copy"`; a rollup reads `kind: "rollup"`; a persisted view `kind: "view"`; a persisted named query `kind: "query"`. A table that was tried and not used is in `considered` with its `reason`. The full result (the REST query response without `compactJson`) also carries the SQL it ran, whose `FROM` names the physical table.
4. **Compare served with live.** Declare an opted-out reader in a scratch model file (`#@ -persist source: x_live is x extend {}`, in a file, not in the query text, where it is not opted out), run the same query on both, and compare the rows; delete the file afterwards.

A query response's `servedFrom` field names the tier that answered: `database` for a table built in the source's own connection, `storage` for a `storage=` table, `live_fallback` when a `storage=` read failed and live answered, and empty when no table answered. The path report's `servedBy.tier` names the same tier.

## Why does this answer live?

Symptom: the source still recomputes on every query. Each rung names the field that says so and its fix. Read the materialization summary row (`state`, `serves`, `reason`, `fixes`), the serve verdict, and the query's path report, and check in order:

0. **Did a build actually run?** First read the answer's `servedBy.mode`, or the server's simulation setting: a simulated item's summary reads `built` with `mode: "simulated"`, so `state` alone does not tell you a table exists. **In simulation, every answer's rows are live by design** (`measuredOn: "live"`): the question there is whether `servedBy` names the table, and no build runs at all, so `malloy-pub materialize` answers 409 `SIMULATION_ACTIVE`. For a real local build, restart with `--no-materialize-simulate`. On a standalone Publisher that is not simulating, publish/load does **not** build - run `malloy-pub materialize` (or enable the scheduler). "Publishes fine, no table" is the *expected* standalone state, not a model bug. On a hosted deployment the build is automatic but best-effort, so a failure is silent - look for a `FAILED` run, and for a ready run with `failures`.
1. **`awaiting_build`** (`serves: after_build`). Nothing is bound yet: no build has bound a table (rung 0). This is not the `*-not-built` warning, which means refused.
2. **`not_buildable`.** Planned, but a build here skips it, for `reason`: `destination_missing` (`storage=` names a destination this environment does not configure; add it, or drop `storage=`), `connection_cannot_hold_table` (built in its own warehouse on a connection that creates no tables; add `storage=` to build it into a storage destination, or drop the annotation), `upstream_unread` (its table was withdrawn after a failed recompile, reload or publish, and an upstream table it was built from could not be read; fix the upstream's read and reload), or `storage_mode` (only on a server that still runs the storage tier off). The item's `fixes` say what to change.
3. **`refused`** (serve verdict `live`, reason `refused`). The package's warnings name each declaration Publisher will not build (`materialize-not-built`, `rollup-not-built`, `persist-view-not-built`, `persist-query-not-built`); `GET …/packages/{pkg}/build-plan` lists them in `refusedSources`, each with its `reason`, and under `omittedSources` any the planner itself failed on. The reasons you will meet most:
   - **`upstream_table_unusable`**: a chained build cannot read its upstream's table where it runs. The message names the upstream and why: an intermediate reaches the warehouse, the upstream is in another destination or tier, or a **collation refusal**. Either the build groups, filters or orders a string its upstream's table records as compared otherwise than live ("which its upstream's table records as compared by … only"), or it compares one Publisher could not follow to a named stored upstream ("could not be followed to the stored table of an upstream it reads"). The first is `reference/storage.md` § Collation; the second is the named-base rule in `reference/chaining.md`, a shape change that needs approval.
   - **`free_parameter`**: the source has a parameter left unbound, so it is a template instantiated per query, with no single relation to store. Store a query source over a bound invocation instead, `source: s1 is s(x is 1) -> { select: * }`, with `#(materialize)` on `s1`. That adds a source, so it is a shape change: show the diff and get approval.
   - **`storage_source_unsupported`**: `storage=` on a connection the storage tier cannot build from (the package's DuckDB sandbox, an environment DuckDB connection). Drop `storage=`, or move the source to a warehouse connection. Under simulation, a source on a proxy connection is planned as its host would plan it, so instead of this refusal you see the reasons the host would give (parameters, givens, merge keys, gates), or `not_knowable_locally` for what needs the host's destination.
   - **`inherited_persist`**: an extension of a v1 `#@ persist` source; migrate the base first. **`needs_qualified_name`**: a BigQuery database table with no dataset in `name=`. An inherited given or gate: move it onto the materialized source itself (`reference/storage.md`, `reference/access-filter.md`).
4. **`failed`, or a ready run's `manifest.failures`.** These are what only a run can find. Two of them name, in `staleUpstreams`, the upstreams that clear them: **`upstream_contract_insufficient`** (an upstream's manifest entry carries no column contract this build can read) and **`upstream_contract_unread`** (an upstream's contract records a string verdict its build's catalog read never obtained). Both are retryable, not refusals: the source builds once those upstreams are rebuilt. A control plane rebuilds them for you. On a standalone server, build the named upstreams with `forceRefresh` and `sourceNames` (`POST …/materializations` with `{"forceRefresh": true, "sourceNames": [...]}`), then build the downstream again. If the upstream's rebuild still cannot read its catalog, the downstream keeps failing `upstream_contract_unread`, and the upstream's build log says why.
5. **`served_copy`: built but not served.** A `served-copy-not-served` warning, or a serve verdict `live` / `served_copy`, means the table exists but the served copy cannot answer from it. `notServedIn` names each model and its reasons (a base whose block cannot be carried, fields not carried, a join the destination cannot reach).
6. **Other verdict reasons.** `stale` (past its freshness window), `contract_missing` or `incompatible` (the bound table no longer holds what its contract records; rebuild it), `row_level_gate`, and `unreachable` (nothing on the published surface reads it). The verdict's `fixes` say what to change.
7. **Does the query take a path the table cannot answer?** Read the path report's `considered`: a join to a source not stored with it, a nested column, a `timezone:` over a time-zone-dependent stored dimension, a string comparison the destination makes unlike live, a stale table. Each is decided per query; the source's other queries still read the table.

**A 403 is not a live answer.** A 403 with `reason: INHERITED_FILTER_UNVERIFIED` ("could not be verified here … This is not a permission rule") is neither a materialization reason nor a gate's denial. A `where:` the source inherits could not be verified to read the fields it was written against, which is a problem in the model's own text. Supplying givens will not help: the model's author fixes the model (`malloy-source-unreachable` covers it).

**Isolation test** - add a trivial, self-contained materialized source in its own file and rebuild:
```malloy
#(materialize) name="scratch_dataset.materialize_smoke_test"
source: materialize_smoke is my_conn.table('some_dataset.some_table') -> { aggregate: n is count() }
```
If **even this** doesn't build after a real run, the problem is package-wide or server-wide: check the server is not simulating, read the run's error, then check that the connection can write the target dataset. If the smoke source builds and your real one doesn't, your real source is the problem: its warning, or its entry in `failures` / `refusedSources`. Delete the smoke file, delete its run (`malloy-pub delete materialization <id>`, record-only), and drop its table (`DELETE …/connections/{connectionName}/materializedTables/{physicalTableName}`, which refuses a table still in use).

## Gotchas

- **`#@ persist` is for views and named queries** - materialize a source with `#(materialize)`, roll up a measure with `#(rollup)`.
- **A tag doesn't build** - only an explicit run, the standalone scheduler, or a hosted control plane does.
- **A server in simulation builds nothing** - its build requests answer 409 `SIMULATION_ACTIVE`; restart with `--no-materialize-simulate` for a real local build.
- **Optimize with annotations, not by reshaping the model** - a new, split or extracted source is a last resort, approved on its own with its diff (`reference/estimating.md`).
- **Quote the name, once** - a name with quotes inside it stops the load; Publisher quotes each segment for you.
- **A ready run can still have lost a source** - read `manifest.failures` and `metadata.refusedSources`.
- **Reuse is by content address, not by name** - `--force-refresh` and every scheduler fire defeat it.
- **Removing a materialized source does not drop its table** - and neither does `delete materialization`, which is record-only. Drop the table once no remaining ready run, of any version (list runs per version with `versionId`), names a table with that name in any place: `DELETE …/connections/{connectionName}/materializedTables/{physicalTableName}` checks that itself and answers 409 `TABLE_IN_USE` otherwise; serving reverts to live in place.
- **A given in the source's own `where:` is applied per caller; inherited from a base it refuses the source** - `reference/storage.md`.
- **A join to a source not stored with it, or a nested column, serves live for the queries that touch it** - the source's own fields still serve from the table.
- **A `#(access_filter)`-gated source freezes its gating column when materialized** - a `storage=` table holds every caller's rows, ungated, in the destination; `reference/access-filter.md`.
- **A chain migrates root-first** - `#(materialize)` on an extension of a `#@ persist` source is refused `inherited_persist`.
