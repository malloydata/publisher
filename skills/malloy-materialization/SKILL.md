---
name: malloy-materialization
description: Use to materialize a Malloy source, roll up a measure or persist a view (`#(materialize)`, `#(rollup)`), to check one before publishing, or when a stored table is not built or not read.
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
- `reference/serving.md` - where a table is built (its own connection; a copy in a lake is an `#(extract)`), where a given may sit, shaping a rollup, and how a stored table is served.
- `reference/chaining.md` - one stored source built **over another stored source**: what makes it build over the parent's table, why one that cannot is refused rather than recomputed from raw, and how to read what happened.
- `reference/refresh.md` - keeping a table current: `freshness`, `schedule`, and `refresh="incremental"`.
- `reference/access-filter.md` - materializing a `#(access_filter)`-gated source, and the bound on a stale access decision.
- `reference/tuning.md` - after building: reading the materialization history to decide what to materialize, stop materializing, or reschedule (recommendations only).
- `reference/workload.md` - choosing what to materialize from the queries people ran: measuring them without the warehouse's result cache, which queries a rollup can answer, how fast a stored table reads (small tables in tens of ms; a large one must be measured), estimating cost per option, and checking it after the build.

## Which annotation to write

| To store | Write |
|---|---|
| a source, in its own warehouse | `#(materialize)`, or `#(materialize) name="schema.table"` to name and place the table |
| a copy of a query's rows in a managed DuckLake database, never answered live | `#(extract) into="lake.orders"` on a query-shaped target, not a materialization (`reference/serving.md`) |
| a measure rolled up to a coarse grain | `#(rollup) grain=["a", "b"]` on the measure, one line per grain |
| a view's result | `#(materialize)` on the `view:` |
| a named query's result | `#(materialize)` on the top-level `query:` |
| nothing, for one reader of a materialized source | `#@ -persist` on that reader |

```malloy
// Annotations on sources the model already declares: no new source, no reshaping.
#(materialize) name="analytics.orders_store"
source: orders is orders_base extend {
  measure: order_count is count()
}

source: sales is orders_base extend {
  #(rollup) grain=["category"]
  #(rollup) grain=["category", "region"]
  measure: revenue is amount.sum()
}
```

Write `#(materialize)` on sources, views and named queries alike; never write `#@ persist` with a key. `#@ persist name="t"` (or any of Publisher's keys on it: `refresh=`, `freshness.*`, `watermark=`, `merge_key=`, `lookback=`, `query_metadata`) fails the publish and the load as `persist-retired-key` on a view or a named query; on a source it warns `deprecated-persist-keys` now and will fail in a future release. Either message is the `#(materialize)` line to write instead. `#(materialize)` and `#(rollup)` are always read: there is no server switch to turn on. Never write `storage=`: on a source it is rewritten at load into an extract, answered only from its copy; on a view or a named query it fails the load (`persist-retired-key`, `materialize-retired-key`); a rollup's is dropped with a warning (`reference/serving.md`). Write `#(rollup)`, never `#@ preaggregate` or `#(preaggregate)`: both are retired, and either fails the load (`preaggregate-retired`), naming the exact `#(rollup)` line to write in its place. Never write `namespace=` on `#(rollup)` either: it is retired and fails the load (`rollup-retired-key`); place the table with `name="<schema>.<table>"`.


What to know about `#(materialize)`:

- **It stores the source as written** - every dimension (computed, private and internal ones too) with its `where:` applied, not a query's output - so a plain `extend` over a table is fine and needs no `-> { select: * }`, and no `##!` flag is needed in its file. Keys are closed: `name`, `refresh`, `watermark`, `merge_key`, `lookback`, `freshness.*`, `query_metadata.*`, `inline`. Any other key fails the publish and the load (`materialize-unknown-key`; the retired `partition=` is `materialize-retired-key`).
- **A base's measures, views and joins are carried** when the base is named by its own name, in the source's file or a file it imports: the served copy writes the base's `extend` block again over the table, and every file that imports the source reads the table. A source the base's block reads that the source's file cannot see (a join to a source the base's file imports) is imported into the served copy for it. It cannot when the base comes in under another name (`import { o is orders } from ...`), or the source's file declares or imports a different source under a name the block reads: then the source is built but answered live, `served-copy-not-served` ("This source inherits fields ..."), serve verdict `live` / `served_copy`. First try what changes no shape: import the base under its own name, or leave the source unmaterialized. Renaming the clashing source, building over a different base, or rewriting the source as a query shape (`orders -> { select: * } extend { ... }`, with the measures declared after it) changes the model's shape: each is a tier-2 change (`reference/estimating.md`), shown as its own diff and approved on its own.
- **An extension that declares its own `#(materialize)` gets its own table**, built over its parent's table rather than recomputing the chain; one that declares none reads its parent's table (`reference/chaining.md`).
- **Joins are references by default.** `inline=["j"]` stores a join_one as `j__<field>` columns, or a join_many as a pair table, which an incremental refresh rebuilds in full (a pair table has no delta). An inlined join_one is keyed by one equality, or by several joined by `and` (`on: dt = spend.dt and campaign = spend.campaign`), each between a field of the joined source and a field of this source of exactly its type; its build fails if the joined source repeats the key (a combination, for several columns, NULLs aside). An `or`, a `!=`, a filter term in `on:`, or a computed side is refused and the source answers live; so is a string key whose collation the build cannot prove one on both sides (any dialect but DuckDB, Postgres and BigQuery), and a Snowflake `timestamptz` key. `docs/materialization.md` has the full rule.
- **A given-reading `where:` must sit on the materialized source itself.** Its own term is left out of the build and applied per caller at read; one inherited from a base refuses the source (`materialize-not-built`) and it answers live (`reference/serving.md`).
- **A source with a row-level gate of its own** (`#(authorize)`, `#(access_filter)`) is built and served past that gate: the table holds every caller's rows, ungated in the warehouse, and the gate is re-applied on every read through Publisher. A row filter it inherits, a gate reached through a join, or a gate over a source whose build reads a given is refused (`reference/access-filter.md`).
- **On BigQuery a database table needs a dataset**: a database `#(materialize)` with no dataset-qualified `name=`, or a rollup whose `name=` (or its base's) gives none, is refused at plan (`needs_qualified_name`) and serves live.
- **The table's name.** Without `name=`, a table takes a readable name, `<package>__<file>__<source>__p<8 hex>`. An unversioned or `scope: "package"` package writes `name=` exactly as given; under `scope: "version"` a `name=` sets the start of the table's name, schema or dataset included, and the version and a hash follow it (`analytics.summary_t__v1_2_0__p<hash>`). No view is ever made at `name=`.

**Legacy `#@ persist` on a source is `#(materialize)`.** Since 0.25.0 a `#@ persist` on a source, bare or keyed, is read as the `#(materialize)` line it means, under every `#(materialize)` rule: the same plan entry, refusals and warnings. A flat key `#@` reads on it (`#@ persist name="x"`) still warns (`deprecated-persist-keys`) with the `#(materialize)` rewrite; a key only `#(materialize)` reads, such as `inline=`, fails the load there (`persist-unknown-key`), so write `#(materialize) inline=[…]`; while a key inside braces (`#@ persist { name="x" }`) is an old key form that fails the load (`annotation-old-key-form`) and names the same rewrite; nothing rebuilds on upgrade (one exception: when a model's `#@ persist` sources cannot be planned for the name fold, a source sharing a build with a refused one may move address and rebuild once, logged and counted as `fold_siblings_unplanned`), and moving a query-shaped source that builds to that line rebuilds it once (one refused under that line's rules, such as a BigQuery `name=` with no dataset, builds nothing either way). `sharing=` and `schedule=` are retired, not deprecated: on a source too they fail the load now (`persist-retired-key`); set them in `publisher.json` instead. An extension that only inherits it has no table of its own and reads its base's; `#(materialize)` on it gives it one, built over the base's stored table with its own refinements applied, whether the base is in the same file or another. A query over a query-shaped `#@ persist` source (`monthly is daily -> { … }`), under either annotation, still builds over that source's table, since the table is its own query output, unless that source's `where:` holds a current-time upper bound its build leaves out (then it builds from the warehouse), its `where:` reads a given (then the query is refused, `reads_given`, and answered live), a source between them opts out with `#@ -persist` (then it recomputes from the warehouse), or the query refines it inline in its own statement (`monthly is daily extend { … } -> { … }`: it recomputes from the warehouse, and its rows can differ from `daily`'s snapshot; name the refinement as a source to keep reading the snapshot); a query over a `#(materialize)` source recomputes from the warehouse (put `#(rollup)` on the upstream's measures to roll up cheaply). When asked to move v1 code to v2, follow `docs/materialization-migration.md` in the Publisher repository: a dry-run publish (`POST .../packages?dryRun=true`) to read the warnings and serve verdicts, then the publish itself (the dry run discards the tree: publish it with its `publisher.json` `version` bumped, or reload it in watch mode), a build, then the path report and a served-versus-live comparison. Keep the source's `name=` when you move it. The legacy `#@ preaggregate` on a measure becomes `#(rollup)`, with its grain written as a list (`grain=["a","b"]`; the comma string `grain="a, b"` fails the load).

## The recipe (get this right and it just works)

1. **`#(materialize)` on the source**, with values quoted:
   ```malloy
   #(materialize) name="my_dataset.my_table"
   source: my_rollup is some_source -> { group_by: ...; aggregate: ... }
   ```
   - **Any source shape builds**: a table with an `extend`, a query source, a `conn.sql("...")`.
   - **Quote the name, once.** A name quoted *inside* the quotes (`name="\"My Table\""`) fails the load, as not a plain identifier path. Publisher quotes each segment itself, so mixed case and reserved words need no extra quoting. The target's container must already exist and be writable by the connection.
   - **The name is not the identity.** A materialized source is identified by a content address of its connection and its build, so a rebuild with unchanged logic reuses the table. An `extend` that declares no `#(materialize)` of its own reads the same table and is not a second build target.
   - **A `name=` is one table on its schema, whichever package asks.** A `name=` is used as written and marked as its package's; if another package already holds it, that source's build is refused (`table_owned_elsewhere` in the run's failures) and it answers live. Give it a different `name=`. Two sources of one package on one `name=` fail the load (`materialization-table-collision`).

   The name rules, `#@ -persist`, persisted views and queries, and every key (`refresh=`, `freshness.*`, `query_metadata.*`, `inline=`) are in `reference/annotation.md`.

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
   - **`scope`** is a package-level contract about sharing tables across published versions. Under `scope: "version"` a standalone server builds each published version into tables of its own, named with the version (`<package>__<file>__<source>__v1_2_0__p<8 hex>`, or a `name=` prefix in its place), reuses only that version's earlier runs, and reclaims them when the version is archived; under `package` an unchanged source's table is shared by every version that computes the same SQL. `schedule` requires `version`. Its deprecated root-level home still works, but the two homes disagreeing **fails the load**.
   - **`freshness`** bounds how old a served table may be, the same way on every mechanism (rollups included) and in both deployments: a standalone run stamps the window on the tables it builds and rebuilds one past it on its next run; a **hosted control plane** stamps its own manifest and schedules refreshes to meet it. A `fallback` is `live` (the default) or `stale_ok`, which keeps serving a stale table; `fail` is retired and fails the load.
   - **`queryMetadata`** tags every build statement and every query for the backend's cost attribution. Root level; the home inside `materialization` is deprecated. Observability only.
   - **`schedule`** is a 5-field UTC cron that **requires `scope: "version"`** and **excludes `freshness`**; it fires only on a standalone server whose scheduler is enabled.

   The coherence rules are rejected at publish and at a policy edit, warned at load, and skipped by the scheduler. `reference/policy.md` has `scope` and `queryMetadata` in full; `reference/refresh.md` has `freshness` and `schedule`.

3. **Validate, then build and confirm.** Locally, run **Validate before publish** (below): it plans, simulates the build and routes your queries with no table written. A dry-run publish (`POST .../packages?dryRun=true` with a `location`) loads the tree as a publish would and answers its warnings, `buildPlan`, `serveVerdicts` and `materializationSummary`, building and binding nothing: no item is `bound`, each is `awaiting_build`, `not_buildable` or `refused` with its reason. Then build where builds run (below) and confirm (**Confirming it worked**).

## Validate before publish (the local workflow)

Run this once a model works, before the package goes to be published. The modeling workflow hands off to it, and the publish workflow runs it. It answers four questions locally, with no table written: is each materialization **valid**, **will it build**, **will it serve** the queries the author cares about, and is it **worth it**.

**Where it runs: the local Publisher in watch mode**, the same server used for modeling and data apps (a scaffolded workspace's `npm start`, or a server started with `--watch-env <env>`), with the agent on its tools. A package published before watch mode needs `--watch-env <env> --init` once. Only packages watch mode mounts in place are simulated; a published version plans as it does without simulation and binds nothing.

**Simulation** is the server setting `materialize.simulate` (`PUBLISHER_MATERIALIZE_SIMULATE=true`, or `--materialize-simulate`; a variable or flag only, never a config-file key). **A scaffolded workspace's `npm start` simulates**: its generated start script carries `--materialize-simulate` beside `--watch-env`, which it requires, and `npm start -- --no-materialize-simulate` turns it off (the last flag wins). **A server started any other way does not**: add the flag beside `--watch-env`. It simulates **direct connections** only in this release (DuckDB, Postgres, BigQuery and the rest, read with your own credentials). With it on, every save that compiles plans each materialization, simulates its build (the build SQL, the table's address and name, its column types and contract, the manifest entry with `mode: "simulated"`), binds placeholder tables, and routes every query through the real router. It writes nothing on any path: no table, no manifest, no drop. A query the router sends to a simulated table gets its rows from live, and its path report says so: `servedBy` names the table that would have answered, `servedBy.mode` is `simulated`, `servedBy.tableSql` (in the full REST response only, never with `compactJson`) is the SQL that would have read it, and `measuredOn` is `live`. `servedFrom` still names the tier that *would* have answered, so never read it alone: read `mode` (over MCP, `execute_query`'s compact `path.servedBy.mode`). Never quote a simulated answer's latency or cost as the table's. An index query on a simulated table's source is refused (`INDEX_SOURCE_UNBUILT`), as with no table.

The steps, in order:

1. **Check.** Compile the package at package scope (`POST …/models/{path}/compile` with `"scope": "package"`, or your host's compile tool at that scope) and read its `materializationSummary` (`serves` is `not_judged` there: a compile binds nothing). An invalid annotation fails the load: fix what it names. A valid one Publisher cannot build is `refused` or `not_buildable`, with a `reason` and `fixes`: work it with **Why does this answer live?** below, or accept it.
2. **Simulate.** Save. Watch mode recompiles and re-runs the plan, the simulated build and the bind. Read each item's row in the `materializationSummary` on the reload response (the package's own status, `GET …/packages/{pkg}/status`, carries the same full summary; `GET /api/v0/status`, and `get_status`, carry each package's `materializationDigest`: counts by state and the items not served): `state` (`bound`, `awaiting_build`, `not_buildable`, `refused`, `failed`; a simulated build reports `bound` with `mode: "simulated"`, so `bound` alone never means a table exists), `serves` (`serves`, `after_build`, `live`, or `not_judged` for a refused item), `reason`, `message`, `fixes`, and `facts`. Each fact (`storedTypes`, `collation`, `rowCount`, `bytes`, `keyUniqueness`, `buildCost`, `reuse`, `freshness`, `limits`, `sameCatalog`, `managed`, and `table` / `builtAt`) carries a `basis`: `exact`, `predicted`, or `not_knowable_locally`, a `method`, and a `band` where approximate (`rowCount`, `bytes` and `buildCost` are upper bounds). A `not_knowable_locally` fact is unknown, not fine; carry it into the tradeoff table as not measured. A save that fails to compile keeps the previous simulation and marks the package `stale: true`.
3. **Read the paths.** Run the author's own queries (their reports' tiles, their app's queries, the questions they named) with `execute_query`, and read each path report: which table would answer (`servedBy`), and for a live answer, the first candidate the router skipped and its `reason`. Under simulation this is the path report the real router gives over the tables the build would make (their real addresses and names), so it shows before publishing which queries a table would answer and why the others would not.
4. **Estimate and show the tradeoff table** (`reference/estimating.md`), from aggregates and metadata only.
5. **Get approval.** The annotations on the existing shape are approved **as a set**. Each shape change (a new or split source, an extracted base, restructured joins, a moved field) is approved **on its own, with its diff**, and only after the annotations are shown not to suffice.
6. **Annotate.** Apply exactly what was approved, save, and read the summary and the path reports again.

**What simulation cannot settle.** The build SQL is compiled and planned, never run, so it is `unvalidated` until a real build: a warehouse permission, a dialect gap or a statement limit first shows there. How fast a table answers is not measured either: every simulated query reads live rows, so a table's read time is known only after a real build. Freshness on the host and build limits are `not_knowable_locally`. Key uniqueness (behind an inlined `join_many` and key-dependent rollups) is `predicted`, from one aggregate per key check (only a count comes back); a real build confirms it. Stored types are predicted (a Postgres `numeric` with no modifier is predicted `DECIMAL(38,0)`). Simulation answers live under live's ceiling, so it can deny a query a served copy would answer. Each metadata read is bounded (15 s, 2 minutes per package); one that fails or runs out of time makes its fact `not_knowable_locally`. Metadata is cached per table, so only `reload_package` sees a warehouse schema or permission change.

**A real local build** means restarting the server with `--no-materialize-simulate` (or `PUBLISHER_MATERIALIZE_SIMULATE=false`): its builds then run for real and report `mode: "local"`. Under simulation, a build request (`malloy-pub materialize`, `POST …/materializations`), a run delete, a table drop and a manifest binding all answer **409 `SIMULATION_ACTIVE`**, and the scheduler does not start. A server cannot start with simulation on under a frozen config or with no watched environment, and a watched package whose `publisher.json` declares a `manifestLocation` still loads but serves live, with a `simulation-manifest-bound` warning.

**Over a proxy connection** (`type: "publisher"`, forwarding to another Publisher), an unpublished package plans a stored source as the type of the host connection the proxy stands for, and its stats are the host's. What depends on the host's configuration (its build times, limits, managed verdicts) is still `not_knowable_locally`.

## Building and refreshing (standalone vs. hosted)

A `#(materialize)` tag declares *what* to materialize; it does not by itself build anything.

- **Standalone Publisher:** publishing or loading a package only computes its build plan - **no table is built until a materialization run executes.** Trigger one explicitly (`malloy-pub materialize --environment <env> --package <pkg> --wait`, or the materialization API) - but **a server in simulation answers that with 409 `SIMULATION_ACTIVE`**: restart it without `--materialize-simulate` for a real local build (**Validate before publish**). Or turn on the opt-in local scheduler (off unless `PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED=true` or `--materialization-scheduler-enabled`; the older `PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER` still works with a deprecation warning) to fire the package's `schedule` cron. Refresh is a re-run or that cron; `freshness` is not a refresh trigger here, so a freshness-only standalone package builds once and is not auto-refreshed. Two flags to know: `--force-refresh` builds every source even when its content address is unchanged (which is what every scheduler fire does), and `--reseed` is the only thing that rebuilds an incremental source from scratch. `--source <name>` (repeatable) builds only the sources it names. `--wait` gives up after **900 s by default** (`--timeout <s>`) and exits non-zero while the build keeps running; `malloy-pub get materialization <id> --environment <env> --package <pkg>` then shows where it got to. When the run settles, `--wait` prints the package's materialization summary, one line per item (state, whether it serves, reason and fix), and exits 0 when built and served, 1 when the run failed, and 2 when built but not served: the manifest did not load, or an item it built answers live for a reason that is not by design (anything but `unreachable`, `row_level_gate` or `inherited_gate`).
- **Hosted (control-plane) deployment:** the build runs automatically on publish, best-effort - a build failure does **not** fail the publish (which is why a broken materialization can look like a silent no-op), and the control plane drives refresh to meet the `freshness` objective.

Two mechanics either way. **One build at a time per package**: a second run requested while one is active is rejected with a 409 conflict rather than queued, and the scheduler skips a fire while a run is active. **A build can be partial**: `sourceNames` on the request builds only the sources it names and leaves the others exactly as they were (live if never built), which is how to add one source to a package without rebuilding the rest.

Either way, a successful publish alone does not prove a table exists - confirm the build separately.

## Confirming it worked

A green run is not proof, and neither is a fast query (on small data a live recompute is fast too). Check what the server says it serves:

1. **The run lists your source, and did not lose it.** A run's detail (`malloy-pub get materialization <id> --environment <env> --package <pkg>`) carries `manifest.entries`, a map keyed by `sourceEntityId` whose values name each built or reused source (`sourceName`) and its physical table. A run can finish `MANIFEST_FILE_READY` having built nothing (every source carried forward unchanged) **or having lost a source**: a source that failed is absent from `entries` and present in `manifest.failures` with its error, and a source the eligibility gate refused is in `metadata.refusedSources`, while the run still reads ready. `metadata.sourcesBuilt` / `sourcesReused` / `sourcesFailed` / `sourcesRefused` are the counts. For a chained build (an extension with its own `#(materialize)`), the entry's `upstreamReuse: "reused"` says it read its parent's table; a query-shaped `#(materialize)` source over another carries none, because it was built from the warehouse - see `reference/chaining.md`.
2. **The source's serve verdict reads `serves`.** The package's serving state, `GET /api/v0/environments/{env}/packages/{pkg}/status`, lists `serveVerdicts`. `live` with reason `served_copy` means the table is built but no query will read it; its `notServedIn` names each model and its reasons, the same as the package's `served-copy-not-served` warnings. Read `notServedIn` on a `serves` verdict too: it names a model that answers the source live while another serves it.
3. **The query names the table.** Every query result carries a path report, `path`. An answer from a `#(materialize)` table reads `servedBy.kind: "materialized"` with `via: "served_copy"`; a rollup reads `kind: "rollup"`; a persisted view `kind: "view"`; a persisted named query `kind: "query"`. A table that was tried and not used is in `considered` with its `reason`. The full result (the REST query response without `compactJson`) also carries the SQL it ran, whose `FROM` names the physical table.
4. **Compare served with live.** Declare an opted-out reader in a scratch model file (`#@ -persist source: x_live is x extend {}`, in a file, not in the query text, where it is not opted out), run the same query on both, and compare the rows; delete the file afterwards.

A query response's `servedFrom` field names the tier that answered: `database` for a table built in the source's own connection, `live_fallback` when a stored table's read failed and live answered, `extract` when an extract's copy answered the query or part of it (the path report says which parts; each extract's data age is `path.servedBy.extracts[].dataAsOf`), and empty when no table answered. The path report's `servedBy.tier` names the same tier. MCP `execute_query` returns both: `servedFrom`, and a compact `path` whose `servedBy` names the table that answered, and whose `firstSkip`, on a live answer, gives why the source's own table was skipped, else a rollup skipped for `MISSING_FIELD` (its grain covers the query, and a field the query asks for is missing), else another rollup skip, with `GRAIN_TOO_COARSE` last (`NOT_BUILT` means build it).

## Why does this answer live?

The ladder for a source that still recomputes on every query is in `reference/why-live.md`: did a build run, then `awaiting_build`, `not_buildable`, `refused`, the serve verdict and the query's path report, each with the field that says so and its fix. Read it before changing an annotation.

## Gotchas

- **`#(materialize)` for sources, views and named queries** - roll up a measure with `#(rollup)`; `#@ persist` with a key fails the load on a view or query (`persist-retired-key`) and warns on a source (`deprecated-persist-keys`), and will fail in a future release; `sharing=`/`schedule=` fail the load on a source too (`persist-retired-key`).
- **A tag doesn't build** - only an explicit run, the standalone scheduler, or a hosted control plane does.
- **A server in simulation builds nothing** - its build requests answer 409 `SIMULATION_ACTIVE`; restart with `--no-materialize-simulate` for a real local build.
- **Optimize with annotations, not by reshaping the model** - a new, split or extracted source is a last resort, approved on its own with its diff (`reference/estimating.md`).
- **Quote the name, once** - a name with quotes inside it stops the load; Publisher quotes each segment for you.
- **A ready run can still have lost a source** - read `manifest.failures` and `metadata.refusedSources`.
- **Reuse is by content address, not by name** - `--force-refresh` and every scheduler fire defeat it.
- **Removing a materialized source does not drop its table** - and neither does `delete materialization`, which is record-only. Drop the table once no remaining ready run, of any version (list runs per version with `versionId`), names a table with that name in any place: `DELETE …/connections/{connectionName}/materializedTables/{physicalTableName}` checks that itself and answers 409 `TABLE_IN_USE` otherwise; serving reverts to live in place.
- **A given in the source's own `where:` is applied per caller; inherited from a base it refuses the source** - `reference/serving.md`.
- **A rollup or a stored view or query over an inherited `where:` needs the base's file imported where callers query** - when the source a `#(rollup)`, a materialized view or a materialized named query reads (or the source it is built from) inherits a `where:` from a base declared in another file, every model file callers query (`index.malloy`, say) must import that file directly: a bare `import "observations_base.malloy"`, not exported. Without it Publisher cannot find where the `where:` is declared and answers every query routed to the table 403 `INHERITED_FILTER_UNVERIFIED` (seen on FeederWatch for a rollup and a stored named query alike). The dry run still says the rollup would serve, because it never routes a query to a bound table. Add the import in the same edit as the rollup. Until malloydata/publisher#2388 ships, this is the workaround. `reference/why-live.md` has the 403.
- **A `#(access_filter)`-gated source freezes its gating column when materialized** - the table holds every caller's rows, ungated; `reference/access-filter.md`.
- **An extension of a `#@ persist` source can take `#(materialize)`** - it then gets its own table, built over the base's stored table.
