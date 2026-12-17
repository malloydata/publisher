# The dbt roadmap

**Status: proposed.** A plan, not a plan of record. Rows marked shipped describe shipped behaviour;
everything else is a proposal until it is built.

> What this is: the technical plan for running Malloy and Publisher alongside dbt. It covers what
> stays in dbt and what can move, the worked example the plan is built around, the developer loop,
> the open-source primitives Publisher provides, and the phases that deliver them. Nothing in the
> phases below is built yet unless a row says it has shipped. The
> [package format](packages.md), [materialization](materialization.md),
> [pre-aggregation](preaggregation.md), and [classification](classification.md) docs describe the
> shipped pieces this plan builds on; [materialization-migration.md](materialization-migration.md)
> maps the v1 annotations onto materialization v2's `#(materialize)` and `#(rollup)`. Importing
> other semantic layers (MetricFlow, Apache Ossie, Snowflake semantic views, Databricks metric
> views), reconciling against them and exporting back is one story across front ends, told in
> [semantic-layer interoperability](semantic-interop.md); this plan keeps the dbt-specific parts.

## The goal

A dbt developer should be able to:

1. take a realistic dbt project;
2. put a governed Malloy data model on top of it in minutes;
3. work in one loop where `dbt build` and Publisher stay in step;
4. end up with metrics that are queryable by people and agents, with joins answered correctly and
   access rules in the model, using only open-source software.

**The framing: dbt does the heavy lifting, and the governed data model is the layer you evolve.**

- **dbt keeps** the transformation work that is expensive, stable and rarely changes shape:
  - landing, cleansing and entity resolution;
  - unions and unpivots;
  - heavy multi-way fact building;
  - SCD2 snapshots;
  - data tests.
- **The governed Malloy data model takes the last mile,** the part that changes every time a
  question changes:
  - marts that aggregate a fact, metrics and dashboard aggregates;
  - serving tables;
  - access rules, classification and curation for agents.
- **There, change is cheap:**
  - a new measure or view needs no rebuild;
  - the model chooses what to materialize, and queries route to the stored tables automatically;
  - access controls and classification live in the model;
  - agents get a curated, documented surface.
- **Decomposing is a choice per layer, not a migration.** The guide below says what stays in dbt as
  clearly as what can move. A team can stop at "Malloy on top of every dbt mart" and change nothing
  in dbt.

## Ground rules

- **Publisher can run dbt as a pipeline origin, or accept an external run.** dbt and dlt are the
  two [external pipelines](external-pipelines.md): Publisher runs each, when it runs it, as a
  one-shot child process per run (JSON on stdin, NDJSON out), never in its own process, and a run is
  part of a build like any other table, started on demand, by the standalone scheduler or by a host's
  control plane.
  - **dbt** ([dbt](dbt.md)): Publisher can run Apache dbt-core in that child, writing in place by
    default, or accept the signal of a run that happened elsewhere (dbt Cloud, Airflow, Dagster), as
    [S6](#the-open-source-primitives) describes. Running dbt is an option beside the external path,
    not a replacement. Either way it reads dbt's artifacts (`semantic_manifest.json`,
    `manifest.json`, `catalog.json`, `run_results.json`). This reverses the earlier rule that
    Publisher never runs dbt.
  - **dlt** ([ingest](ingest-design.md)): raw data lands in a DuckLake catalog through the admin API's
    loads ([ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api)); the `dlt-sync`
    skill runs a dlt pipeline locally and lands each stream that way today. Planned: ingestion
    declared in the package with `#(pipeline) dlt=`, which Publisher runs as a pipeline child.
- **Open source first.** Capability lands in the open-source Publisher: anything that defines
  _what_ the system can do (a declaration surface, a build mechanic, a check). A managed offering
  can host dbt and dlt runs on top of these primitives, in isolated per-build runners, and add
  scheduling against freshness objectives, cross-version reuse and fleet operations. Every step of
  the developer loop below runs from the open-source Publisher alone, with no account.
- **Access controls hold only behind a gateway.** Every governance claim in this plan, from
  `#(access_filter)` to gated materialization, is enforced only when an authenticating gateway sets
  the givens and is the only way to reach Publisher
  ([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)).

**The single-node floor, as shipped.** A standalone Publisher already runs the whole
materialization loop on one node: an opt-in cron scheduler
([the standalone scheduler](materialization.md#the-standalone-scheduler)); a local run store and
incremental ledger, with an API to hand the ledger back from outside
([supplying the ledger yourself](materialization.md#supplying-the-ledger-yourself)); freshness
windows and fallbacks that age a table at serve time
([freshness](materialization.md#freshness-a-window-and-a-fallback)); an auto-run that reclaims a
renamed table it can prove is its own and lists the ones it keeps
([the rename rule](materialization.md#the-rename-rule)); and a guarded drop route
([the drop route](materialization.md#the-drop-route)). What stays with a hosted control plane: the
two-phase build that also builds indexes, scheduling refresh against freshness objectives rather
than a cron, and distributing manifests across a fleet
([standalone vs. hosted](materialization.md#standalone-vs-hosted-control-plane-deployments)). The
hooks for a host are open: `buildInstructions` on a run, a bound `manifestLocation`, and the ledger
echo.

**The `malloy-pub` CLI installs from npm** as `@malloy-publisher/cli`, released in lockstep with the
server (`npx @malloy-publisher/cli@latest`, or a global install for the `malloy-pub` binary). It is
documented in [manage it with the CLI](materialization.md#manage-it-with-the-cli). Most of the
developer loop reaches users through it.

## The decomposition guide: what stays in dbt and what can move

Every row reflects shipped Publisher behaviour.

| dbt layer                                                                 | Recommendation                                        | Why                                                                                                                                                                                                                                                                                                                 |
| ------------------------------------------------------------------------- | ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Sources, EL, raw landing**                                              | Your EL tool, or dlt into a DuckLake catalog          | The `dlt-sync` skill lands dlt streams through the admin API's loads today; ingestion declared with `#(pipeline) dlt=` and run by Publisher is planned (see [ground rules](#ground-rules)). dbt does no EL, so nothing here moves out of dbt.                                                                              |
| **Staging** (cleansing, entity resolution, unions, unpivots, date spines) | **Stay in dbt**                                       | Malloy has no set operations or non-linear pipelines. A `connection.sql()` source can carry staging SQL verbatim, but build ordering between SQL sources is unproven (see [staging](#staging-sql-sources-now-language-later)).                                                                                      |
| **Snapshots (SCD2)**                                                      | **Stay in dbt**                                       | Not built in Malloy. Read dbt's snapshot tables as sources (see [SCD2](#state-scd2-as-a-realization-mode)).                                                                                                                                                                                                         |
| **Intermediate / fact building** (heavy multi-way joins)                  | **Mostly dbt**                                        | Malloy owns the joins it reads by reference at query time. A wide fan-in DAG of intermediate tables stays in dbt.                                                                                                                                                                                                   |
| **Marts that aggregate a fact** (`group_by` + measures)                   | **Can move: the sweet spot**                          | Two routes, both routed automatically (queries unchanged, and the [path report](materialization.md#which-table-answered-a-query-the-path-report) names the table): `#(rollup) grain=[…]` on the fact's measures, where the smallest covering rollup answers, or a `-> { group_by … }` source with `#(materialize)`. |
| **Incremental marts**                                                     | Can move on **Postgres, BigQuery, Snowflake, DuckDB** | Watermark, merge key and lookback ([incremental refresh](materialization.md#incremental-refresh)); DuckDB since 0.19.0. Not on Databricks.                                                                                                                                                                          |
| **Metrics / semantic layer**                                              | **Move**                                              | Measures, joins, nesting and governance; the importer is P2 ([interop](semantic-interop.md)).                                                                                                                                                                                                                       |
| **Exposures, BI extracts, dashboard tables**                              | **Move**                                              | [Reports](reports.md), persisted named queries (a dashboard's result answers every spelling of it), `inline=` tables, MCP and [data apps](html-data-apps.md).                                                                                                                                                       |
| **Tests, contracts, seeds**                                               | **Tests stay in dbt.** Contracts are shared.          | No data-test framework in Malloy yet. Contracts: `compile_model`, the [serve verdict](materialization.md#will-it-serve-the-serve-verdict), column contracts on stored tables, `#(carries)`.                                                                                                                         |
| **Per-tenant variance**                                                   | Outside both, for now                                 | Package variants are planned, not built.                                                                                                                                                                                                                                                                            |

**What the layer you evolve buys you,** each tied to a shipped feature:

1. **Change without a rebuild.**
   - A stored table's identity is a content address, not its name.
   - Adding measures, views, joins or extensions over a stored source needs no rebuild, because the
     served copy re-evaluates them at read.
   - Rollups only accelerate: an unbuilt or stale rollup answers from the base (main today;
  [inputs](inputs.md#5-serving-and-refusal) replaces stale-rollup skipping generally: within its
  bound a stale rollup answers, marked stale).
   - `compile_model` at package scope, and a `dryRun` publish, preview an edit.
2. **Governance in the model.**
   - `index.malloy` [curates the published surface](discovery-and-access.md);
   - [`#(authorize)`](authorize.md) and [`#(access_filter)`](row-level-access.md) on
     [givens](givens.md);
   - [`#(classification)` and `#(carries)`](classification.md);
   - one [access record](access-record.md) per query.
   - A gated source is built and served behind its own gate once that gate is proven, the gate
     grafted onto the stored table and proven on every read
     ([gated sources](materialization.md#access_filter-gated-sources-and-materialization)).
3. **Ready for agents.**
   - `get_context` grounding over MCP, curation, and `#(doc)` (carried from dbt descriptions by the
     importer);
   - stable warning codes where agents retrieve;
   - the eval loop.
4. **Cost and performance.**
   - Materialize only what published sources reach (the `unreachable` verdict);
   - small rollups serve dashboards, and persisted queries back report tiles;
   - [extracts](extracts.md): a query's rows copied into a managed DuckLake database and read in
     place of the origin, never live (shipped in 0.19.0);
   - billing tags on every statement.

## Where Malloy and Publisher stand against dbt's capabilities

Scored against what teams use dbt for, weighted by usage in production deployments running the
dbt → Malloy pattern today. "The platform" means the open-source Publisher plus, where a row says
so, a hosted control plane.

| dbt capability                                                                      | Where Malloy and Publisher stand                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Verdict                                              |
| ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------- |
| DAG, `ref()`, build order, selective builds                                         | Run and build-plan DAG, scoped reruns (`sourceNames`), content-addressed reuse, chained builds (a stored table builds from the stored tables it reads, across files), copies into a managed DuckLake database (`#(extract) into=`, which can chain one copy over another), a guarded drop route, and an auto-run that reclaims a renamed table it can prove is its own. Scheduling against freshness objectives is a hosted control plane's; standalone, the scheduler is a cron                                                                                                                                                                                                                                                                                                                                                                                          | **Closed**                                           |
| Incremental models                                                                  | `refresh="incremental"` with `watermark=`/`merge_key=` on Postgres, BigQuery, Snowflake and DuckDB sources, into the source's own connection; an [extract](extracts.md#incremental-extracts) refreshes incrementally on every origin it reads, each refresh a generation of its own. For both, a delta reads from the previous recorded mark, less `lookback=`, through the source's newest watermark, and the mark is capped below the clock, so it never passes real data (0.22.0). Rows a delta never read are reported (`lateRows`, `incremental-late-rows`), and without `merge_key=` a refresh replaces the whole range it re-reads, so deletions in it carry through. On other dialects the source is refused and answered live until it declares `refresh="full"`                                                                                                 | **Closed** (Postgres, BigQuery, Snowflake, DuckDB)   |
| Materialization configs                                                             | One annotation: `#(materialize)` on a source, `#(extract) into="…"` for a copy in a managed DuckLake database (`storage=` is retired: the load rewrites it into an extract, with a `storage-rewritten` warning), `#(rollup) grain=[…]` on a measure, `#(materialize)` on a view or a named query, `#(index)` on a dimension. `name=` is optional and only places the table; without it Publisher picks a readable name, and every database table a build writes carries its package's ownership mark. `#@ preaggregate` is retired: a note in it fails the publish and the load as `preaggregate-retired` ([pre-aggregation](preaggregation.md#the-retired-spellings)); v1 `#@ persist` is deprecated: 0.27.0 reads it as `#(materialize)` with a `deprecated-persist` warning, and 0.28.0 fails the load (`persist-retired`)                                                                                                                                                                                                                                                                      | **Closed**                                           |
| Test framework (severities, scoping)                                                | Nothing today. Data tests: design in progress. Unit tests (fixture → expected result, offline on the duckdb sandbox): proposed in [declared shapes](#declared-shapes-the-binding-to-dbt-and-hermetic-tests)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | Open · design in progress                            |
| Enforced contracts                                                                  | _Downstream, in policy terms:_ `#(carries)` on an entry point refuses the package load when any field reachable from it carries a [class](classification.md) the list omits, or none (a preview). _Pre-merge:_ `compile_model` at `package` scope (and a `dryRun` publish) compiles every file as a reload would, without serving the result; the serve verdict and path report say whether a stored table will answer. Still open: _upstream_ (warehouse → model), where compile catches shape errors deep in a model rather than at a named boundary ([declared shapes](#declared-shapes-the-binding-to-dbt-and-hermetic-tests) proposes that boundary); and the output-space contract, where a removed view field compiles clean and breaks dashboards and agents silently                                                                                             | Partly closed · the rest lands in S4, P4 and `check` |
| Seeds                                                                               | Package-local CSVs already work: the per-package duckdb reads `.csv`/`.xlsx` in place, versioned with the package. Missing: joinability. The CSV sits on the sandbox connection and the marts on the warehouse connection, and Malloy can't join across them. The join is refused at compile (`join-connection-mismatch`). [Extracts](extracts.md#joining-extracts-from-two-connections) may close it: two extracts re-root onto one managed connection, where they join, so a copy of the seed and a copy of the mart could. On DuckLake the seed need not be an extract: an admin-API table PUT already copies a CSV (`{"source": {"uri": "…/orders.csv", "format": "csv"}}`) into the catalog's `main`, which the managed connection reads ([ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api)), beside the extracted mart. Neither join is tried yet | **Mostly closed**                                    |
| SCD2 snapshots                                                                      | The incremental machinery (watermark ledger, stable physical naming, transactional in-place advance, retry discipline) is most of the write path. But the shipped modes can't hold history (`merge` overwrites the prior value; a no-key refresh replaces the range it re-reads), and the cache lifecycle discards accumulated observations. The lifecycle footing exists: stored tables keyed by content address, an ownership mark on every database table a build writes, and a reclaim that never drops a table at an author's `name=` (outside `scope: "version"`) and lists every table it keeps                                                                                                                                                                                                                                                                    | Open · a write path and lifecycle exemptions         |
| Staging query shapes (`UNION ALL`, correlated date explosion, non-linear pipelines) | `connection.sql()` sources are already persistable, so staging SQL can be lifted verbatim                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | Open · bridged; closed only by language work         |
| Feature-flag DAG pruning, dispatch hooks, templating                                | Givens cover value substitution; per-tenant variance requires an external build step today                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Open · package variants                              |
| Macros and packages (reuse across projects and tenants)                             | npm-style package dependencies for Malloy packages and override sources (a package declares a typed default (a [declared shape](#declared-shapes-the-binding-to-dbt-and-hermetic-tests)), and a consumer rebinds it) are on ice with every cross-package reference ([variance](#variance-per-tenant-compilation)); expression-level macros are language work                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Open · package dependencies and override sources     |

The remaining gap is four things: governance (tests, contracts, seeds), state (SCD2), staging
expressiveness, and variance. That is why the decomposition guide keeps staging, snapshots and tests
in dbt.

### Stored answers you can trust

Moving a mart into the model is worth doing only if the stored answer is the answer. The rule is
strict: **a stored table answers only when Publisher can show it matches live, and otherwise the
query answers live**; the known exceptions are listed below. Every result carries a
[path report](materialization.md#which-table-answered-a-query-the-path-report) naming the table
that answered and why every other candidate did not. What the check covers today:

- **Row-level gates.** A gated source's table is admitted only when its gate is proven to be the
  entry point's own row filter or `#(authorize)` lock, and the gate is grafted onto the stored table
  and proven again on every read, exactly as on live
  ([gated sources](materialization.md#access_filter-gated-sources-and-materialization)).
- **Collation.** For a Postgres, DuckDB or BigQuery source, a string compares on the stored table as
  the source compares it, or the query answers live (a BigQuery column's collation is read from its
  dataset's catalog; a Snowflake column's collation is not yet judged for ordering). An [extract](extracts.md)'s copy in DuckLake compares
  exactly and is never answered live, so a column whose origin compares otherwise is a finding
  (`extract-collation-unacknowledged`, under [the outcome rule](extracts.md#findings)) until the
  author declares `#(column) compare="exact"` on it; where only the order differs, the package
  carries an `extract-collation-order` warning until it is declared. A Postgres database-tier table read past a gate or under a scope is
  checked against its source's collation on every answer, matched by identity (provider, locales,
  library version), not by name.
- **Numbers and time.** A Postgres `numeric` is stored exactly or answered live; a big integer past
  2^53 is served with live's JSON type; an extract stores a numeric as a DECIMAL of fixed scale, and one
  with no fixed scale is a finding (`extract-numeric-unconstrained`), and a value its copy cannot hold fails the build
  (`extract-precision-lost`); and a value stored in the build's time zone answers live under a query that sets
  its own `timezone:`
  ([stored column types](materialization.md#stored-column-types-follow-the-model-not-the-warehouse)).
- **Served equals live, checked.** A nightly scenario suite runs a real Publisher against a
  throwaway Postgres and a local DuckLake, asserting each answer's rows and the tier that produced
  it.

The honest costs. An extract is never answered live, so its differences are the author's to accept:
a column declared `compare="exact"` compares, groups and orders exactly where its origin may not, and
every answer reads the copy as of its generation's `dataAsOf`, until `freshness.max` expires it. On a
stored table, `freshness.fallback="stale_ok"` serves a table past its window by design ([freshness](materialization.md#freshness-a-window-and-a-fallback)). The
executed served-against-live evidence is DuckDB, plus Postgres-to-DuckLake through the nightly suite;
BigQuery, Snowflake, Databricks and MotherDuck have none yet
([the v2 plan](materialization-v2-plan.md)).

## The example: jaffle-shop

**The base pipeline:** [`dbt-labs/jaffle-shop`](https://github.com/dbt-labs/jaffle-shop) `main`,
pinned to a commit, on DuckDB.

- It is dbt Labs' canonical sandbox, and the only maintained example with metrics in the current
  semantic-layer spec: 6 semantic models, 23 metrics (simple, ratio, derived with a one-month offset,
  cumulative) and 3 saved queries.
- It builds with no credentials on dbt-core 1.12 and on dbt-oss 2.x, and `mf query` answers its
  metrics locally.
- **Data:** the repo's one year of seeds, or several years generated with jafgen (Apache-2.0) for
  seasonality. The generated set is preferred.

**Cloned at setup, never vendored.** jaffle-shop carries no license, so none of its files are
committed to this repo. The example's setup script clones it at the pinned commit. The fallback, if
that ever stops being workable: Apache-licensed dbt models of our own over jafgen data, starting from
the `dbt init` jaffle template.

**Toolchain:**

- **dbt-core 1.12, dbt-duckdb and dbt-metricflow** as the default: Apache throughout, with `mf` for
  reconciliation in one environment, run with `--no-version-check`.
- **dbt-oss 2.x** as a second CI job. Its Info Schema Parquet files are directly readable by Malloy
  over DuckDB. The default switches once 2.x is the norm and emits Ossie.
- **Not** the proprietary `dbt` package.

**Where it lives:** `examples/dbt-jaffle-shop/`, a scaffolded workspace:

- `setup.sh`: clone at the pinned commit, generate data, `dbt build`;
- the Malloy package over the dbt marts;
- `reconcile/`: the reconciliation harness, which CI runs;
- `showcase.malloy`: a report demonstrating nested drill-down, a fan-out join, a rollup serving a
  dashboard, and a givens-gated view;
- a README that walks the developer loop.

No dbt code or data is committed; it is all generated at setup.

**One dbt target switches between local and cloud.** The same example runs on a local DuckDB file or
on MotherDuck (including a DuckLake database there) by changing dbt's target and the matching
connection:

- **dbt:** `profiles.yml` has a `local` target (a DuckDB file) and a `motherduck` target (an `md:`
  path, with the token read from `MOTHERDUCK_TOKEN`); `--target` or `DBT_TARGET` picks one.
- **Publisher:** the package's connection config matches it: a `duckdb` connection for `local`, a
  `motherduck` connection for the cloud. `dbt.target` records which target the bindings were
  generated against.
- **Local is the default, with zero credentials.** A clean clone, `setup.sh` and `npm start` need no
  account. The cloud target is opt-in, and its CI job runs only when a token is configured.
- The Malloy model does not change between dbt targets: the importer writes logical `#(pipeline) dbt=`
  references, so only the connection and the schema resolve differently.

**Two configurations of the same project, side by side:**

- **A, "Malloy on top of every mart":** dbt builds every jaffle model, and Malloy sits on all the
  marts with the 23 metrics. Nothing in dbt changes. This is the on-ramp.
- **B, "decomposed":**
  - dbt keeps staging, the fact models (`orders`, `order_items`) and the dimensions;
  - the aggregate mart `customers` (lifetime order count, spend, first and last order, customer
    type) becomes a Malloy source with `#(materialize)`;
  - the dashboard grains become `#(rollup)`s on the order facts;
  - governance and curation are added in the model: `#(classification)` on customer PII, a
    store-manager given with `#(access_filter)`, `index.malloy` curation and `#(doc)` from dbt
    descriptions;
  - governed sources are served from stored tables with their gates grafted on and re-proven, which
    needs no setting (`PUBLISHER_MATERIALIZE_GATED_SOURCES` was removed). The README explains the
    at-rest caveat (a stored table holds every caller's rows) and the gateway caveat.

  `dbt build` gets smaller, and the last mile is served from stored tables with queries unchanged.

- **Checks:**
  - A and B reconcile with each other and with `mf query`;
  - served equals live per given, for each store manager;
  - the path report shows which stored table answered.
- **To verify in P1:** that the `customers` mart's logic is a clean `group_by` over orders. If it
  isn't, configuration B moves the mart that is.

## The developer loop

```
dbt build ──► DuckDB marts ──► malloy-pub dbt import ──► contracts/ + generated/ (+ hand-edited)
    │                                 (once, or on demand)                 │
    │                                                                      ▼
    └──── on every dbt build ──► malloy-pub dbt refresh ──► served via REST / MCP / Console
                                  (table-changes: schema refetch              │
                                   + scoped materialize)                      ▼
CI: dbt build → malloy-pub dbt check → publisher --check → reconcile (mf query vs Malloy)
    → malloy-pub dbt exposures
```

| Step       | What the developer does                                                                  | What exists                                                                                                                                                                                                                                                                                                                                                                               | What to build                                                                                                                          |
| ---------- | ---------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Start   | `npm create @malloy-publisher/malloy-package@latest jaffle -- --dbt ../jaffle-shop`      | the [scaffolder](scaffolding.md), with `--data` only                                                                                                                                                                                                                                                                                                                                      | a `--dbt <project>` flag that takes a project directory, finds the DuckDB target and seeds the package                                 |
| 2. Model   | Get a Malloy source per dbt mart, joins from dbt entities, and measures from dbt metrics | `search_database_schema` gives `source:` lines; nothing reads dbt                                                                                                                                                                                                                                                                                                                         | **the importer (P2):** `malloy-pub dbt import` writes `contracts/` and `generated/`                                                     |
| 3. Docs    | dbt `description:`s appear as `#(doc)` and in `get_context`                              | BigQuery `persist_docs` only                                                                                                                                                                                                                                                                                                                                                              | the importer writes `#(doc)` from `manifest.json`                                                                                      |
| 4. Iterate | Edit and save; watch mode recompiles; ask questions over MCP                             | works today (watch mode, `compile_model`, `reload_package`)                                                                                                                                                                                                                                                                                                                               | —                                                                                                                                      |
| 5. Rebuild | `dbt build` changes a mart, and Publisher picks it up                                    | an explicit reload or publish refetches table schemas; the scoped materialize endpoint takes `sourceNames`                                                                                                                                                                                                                                                                                | `malloy-pub dbt refresh` over `table-changes` (S6): refetch + scoped materialize for the sources reading the changed models; it sends the run's start (`invocation_started_at`, or `--run-started-at`)            |
| 6. CI      | One PR check covers dbt and Malloy                                                       | `compile_model` at package scope; `publisher --check` ships ([check mode](configuration.md#check-mode-for-ci); text and GitHub output) and compiles against the config's real connections, so it needs the warehouse and does not run offline; `GET /health/readiness?strict=true` answers 503 while a package is failed or stale ([readiness probes](configuration.md#readiness-probes)) | `malloy-pub dbt check`, the shared result format on `publisher --check` (`--check-format`, the JSON document), plus the reconcile step |
| 7. Lineage | Malloy sources and reports show in dbt's DAG                                             | —                                                                                                                                                                                                                                                                                                                                                                                         | `malloy-pub dbt exposures` (S8)                                                                                                        |
| 8. Drift   | A renamed or dropped dbt column is caught before it breaks a query                       | the column contract on materialized tables                                                                                                                                                                                                                                                                                                                                                | `malloy-pub dbt check` (`dbt-column-removed` and the other drift codes); column pins in P4                                             |

### The shared check result format

Every front end that answers "is this right?" reports the same way: `publisher --check`,
`malloy-pub check` (with `malloy-pub dbt check` as its narrow form), the findings of
`malloy-pub dbt import`, and the verdicts of `malloy-pub dbt refresh`. The format (exit codes,
`text`, `github` and JSON output, a problem's fields including the optional `why` and `fix`, and the
code namespace) is defined once, in [the check format](check-format.md). The dbt family's codes
are `dbt-*` (listed under [the names](#the-names)). At load, a dbt binding maps Malloy's
`user-type-*` codes onto the shared `load-type-field-*` codes with `detail.provider: "dbt"`
([inputs](inputs.md#4-the-binding-check)); `dbt-column-*` stays for `dbt check`
and S4, which compare against dbt's own declaration. `--allow` accepts only `dbt-doc-changed` in
v1. What `dbt-*` drift does, and how it differs from load-time binding drift, is the [check format](check-format.md#codes)'s rule.

## The open-source primitives

A single package or repo can hold the dbt project and the Malloy models and stay in sync on every
edit, run and publish. Publisher provides each piece as an open primitive. Publisher can run dbt itself, in a
[pipeline child](external-pipelines.md) ([S13](#the-open-source-primitives)), and a dbt run that
happens elsewhere signals Publisher ([S6](#the-open-source-primitives)).

| #   | Capability                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | What it enables                                                                                                                                                         | Status                                                                                                                                                                                                                                              |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| S1  | **A dbt project inside a package.** A `dbt/` directory beside the Malloy files, and a `dbt` block in `publisher.json` (keys under [the names](#the-names)). The key set is closed, like `persist`'s: an unknown key warns `dbt-unknown-key`, and keys a managed offering uses are reserved by name. Publisher ignores the dbt sources when loading models. Proposed with the [dbt child](dbt.md) (S13): an engine key, `child` or `external` (the proposed `dbt.engine` collides with the dbt-version key under [the names](#the-names)), chooses whether Publisher runs the project or accepts an external run; under `child`, `dbt.target` is Publisher's, the target it generates `profiles.yml` for from the package's connection, and the artifact keys (`dbt.manifest`, `dbt.semanticManifest`, `dbt.catalog`) become overrides of the paths a run writes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | One repo, one package                                                                                                                                                   | design                                                                                                                                                                                                                                              |
| S2  | **Committed code generation, checked for currency.** One generator, `malloy-pub dbt import`, writes `contracts/<connection>.malloy` (a [declared shape](#declared-shapes-the-binding-to-dbt-and-hermetic-tests), `<Relation>T`, per dbt node read on that connection, types only) and `generated/dbt/` (the `conn.table('…')::T` injection point carrying `#(pipeline) dbt="<unique_id>"`, then the semantics), which hand-written files import and extend; there is no `bindings/` ([semantic-interop §3](semantic-interop.md#3-every-import-emits-contracts), proposal 9). The dbt check, `malloy-pub dbt check` (the narrow form of `malloy-pub check`), writes nothing and fails with `import-generated-stale` when they are stale against the current manifests.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | A dbt metric change can't merge without its Malloy counterpart                                                                                                          | with P2                                                                                                                                                                                                                                             |
| S3  | **Manifest-pinned versions.** At publish, Publisher records `Package.dbt { manifestHash, dbtVersion }` on the package version, and the package's `/status` entry shows `dbt.manifestHash`. The project's git ref is already covered by `contentHash`, `gitRef` and `gitCommitSha`; `dbt.gitCommitSha` is added only when `dbt.project` lies outside the package.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | A version pins both halves, rollback restores the pinned metadata (the table contents only once S10 gives each version its own schema; until then a later dbt run can overwrite what a rolled-back version reads), and a mismatch between what dbt built and what Malloy expects is visible. One branch, one pin, with no hand pairing | design                                                                                                                                                                                                                                              |
| S4  | **Manifest-at-publish validation.** A publish, or a `dryRun` publish, given a dbt manifest checks that every dbt relation the model reads exists with compatible columns, and reports with stable codes (`dbt-relation-missing`, `dbt-column-removed`, `dbt-column-retyped`, …) under the [check format](check-format.md#codes)'s rule for `dbt-*` drift; a bound table that breaks its contract is refused at load by the `load-*` check ([inputs §5](inputs.md#5-serving-and-refusal)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | No publish that serves against tables dbt hasn't built, or has changed                                                                                                  | design; uses the shared check format                                                                                                                                                                                                                |
| S5  | **dbt-relation lineage.** The build plan answers which Malloy sources and stored tables read each dbt relation.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `table-changes` knows exactly what to rebuild, and lineage spans the dbt DAG and Malloy sources                                                                         | **Mostly shipped.** `PersistSourcePlan.reads` and `upstreamSchemas` are on the build plan ([`PersistSourcePlan`](../api-doc/v0/components/schemas/PersistSourcePlan.yaml)). What remains is mapping dbt `unique_id`s to those table paths, which the CLI does from the `#(pipeline) dbt=` on each generated injection point. No new API name. |
| S6  | **A run-finished hook, dbt's emitter of "new data arrived".** `POST …/packages/{pkg}/table-changes` with `{changedTables[], failedTables[]}` (items shaped like `TableRead`) answers 202 with the started materialization. It refetches the schemas of the changed tables (S11), re-checks the affected bindings against their types, and rebuilds exactly the dependent sources (via S5): by the data-version rule where a table has one (a lake table's snapshot id), and with `forceRefresh` where it has none, as a dbt relation in a warehouse usually does. Its core is an internal step keyed by connection and changed tables, and it is the one implementation of the [inputs](inputs.md#6-drift-and-recovery) event "new data arrived": every producer calls it once per run, with the batch [inputs](inputs.md#6-drift-and-recovery) defines; the producers are those inputs lists (dbt, ingest, an extract generation, an environment rebind), and a new extract generation rebuilds nothing, since its readers answer from it ([inputs](inputs.md#6-drift-and-recovery)). The route maps onto it directly: `changedTables` fills `changed[]` and `failedTables` fills `failed[]`, each item a `TableRead` to which Publisher adds the handle the binding names (the table path in the `conn.table()` form, and the `unique_id` only in the literal `virtual()` form, as [inputs §2](inputs.md#2-contracts) says); `asOf` is the run's start ([freshness](freshness.md#5-open-decisions), Decision 10): a run of the [dbt child](dbt.md#4-plan-run-and-manifest) (S13) uses the time Publisher started the child; on the route, `metadata.invocation_started_at` from the `run_results.json` that `dbt refresh` sends, or a run start the caller sends explicitly in the body's `runStartedAt` (`dbt refresh --run-started-at <time>`). A caller that is not dbt (an ingest tool, a script) has no run results and must send `runStartedAt`. Without either, the route refuses the call with `table-changes-run-start-missing` rather than take a later time, such as its own receipt time or `generated_at` less `elapsed_time`, which would make the data look newer than it is. The route, with its package and `TableRead` shape, is the front for dbt, and `malloy-pub dbt refresh --run-results target/run_results.json` is its client. dlt's runs call the core: an ingest is a plan entry in its own package's run, so that package's readers rebuild in the same run, after the ingest. Another package reads a landed table only by its path, as a plain relation, which is today's behaviour and not a provider resolution (cross-package references are on ice); for those readers the run calls the core once at its end, naming only the matched sources (`sourceNames`), so a rebuild there never pulls those packages' own ingests. The per-run grain matters for dlt too: a sync lands one table per stream, each with its own `loads` commit, so a rebuild per load could store a new `orders` joined with an old `customers` (the window S7 closes). One call after the run's last commit, naming every table it changed, avoids that, and brings the schema refetch (S11) dlt needs as a source's columns grow. Failed or skipped dbt models leave their dependents serving their last good tables, with a `dbt-upstream-run-failed` warning. A failed run does not override freshness: a dependent follows [inputs §5](inputs.md#5-serving-and-refusal). A failed dbt model leaves its relation old but intact, which is not a broken upstream. A plain source over the dbt output serves that relation within its bound and is refused once past it, since a pipeline output is never live (decided, planned; [freshness](freshness.md#5-open-decisions), Decision 13, which also phases in-place enforcement). A warehouse-backed stored table over it follows Decision 6: it serves its last good table within its bound (stale past its window), answers live past it under `live`, its own query reading the dbt relation, with no `upstream_rebuilding` marker, and is refused under `refuse`, or if the upstream actually fails its own contract. A model dbt wrote before it failed is the exception, under the [dbt child](dbt.md#4-plan-run-and-manifest) as on an external run: one whose test failed after the write, or a microbatch's `partial success`. Its relation already holds the new or partial data, so a stored table answering live past its bound reads that data, still with no `upstream_rebuilding` marker; the live-fallback policy is unchanged, and the answer is what the relation now holds; a dependent whose relations are still mid-rebuild follows S7 ([freshness](freshness.md), Decision 6). The route stays the front for external runs; a run of the [dbt child](dbt.md#4-plan-run-and-manifest) (S13) calls the core directly, once at its end, as an ingest does. | "dbt ran, so Malloy is fresh", from any orchestrator, and the same after a dlt sync. One run-driven pickup covers metadata and warehouse schema together                | The scoped materialize endpoint exists; the endpoint and the mapping are new. A hosted control plane can drive the same mechanics from its own events.                                                                                              |
| S7  | **Consistency during a run, for stored tables.** While a dbt run is in progress, a materialized source whose dbt relations are mid-rebuild keeps answering from its last good stored table within its freshness bound, and the answer carries the serve-verdict reason `upstream_rebuilding`. Past its bound, a warehouse-backed source under `freshness.fallback="live"` answers live, and that answer is marked `upstream_rebuilding`, since it may mix old and new relations; an extract, ingest or dbt-provided source is refused, since a pipeline output is never live (freshness Decision 13). This is [inputs §5](inputs.md#5-serving-and-refusal)'s serving rule ([freshness](freshness.md), Decision 6). This changes main, which has no run-in-progress signal, answers live past the window under the default `live` fallback ([materialization](materialization.md#freshness-a-window-and-a-fallback)), and answers live once a table's upstream has changed under it (`upstream_altered`).                                                                                                                                                                                                                                                                                                                                                                                      | No window where a stored table is rebuilt from half-built dbt tables                                                                                                    | Partly shipped (column contracts, freshness, serve verdicts); the "run in progress" signal and `upstream_rebuilding` are new. The run-start signal is open. A sketch: a run-started call on S6's core names the relations the run will rebuild, holds scheduled builds of the sources that read them until the run-finished call, and carries a lease, so an interrupted run that never finishes clears itself when the lease expires. It can't protect plain sources over dbt outputs, which read dbt's tables directly mid-run; only S10 can. For a run of the [dbt child](dbt.md) (S13) the run start is known, because Publisher started the run: the signal stays open only for external runs.                                |
| S8  | **Exposures write-back.** `malloy-pub dbt exposures` writes dbt `exposures:` YAML for Malloy sources (semantic entry points, not only dashboards), reports and data apps, so they appear in dbt's DAG and `dbt build -s +exposure:…` works.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Two-way lineage                                                                                                                                                         | P3                                                                                                                                                                                                                                                  |
| S9  | **dbt tests as signals.** Read `run_results.json` test outcomes. A failing test on a relation a source reads surfaces as a package warning, and optionally a verdict, with dbt's severities.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | Quality gates span both halves                                                                                                                                          | later, with P4. For a run of the [dbt child](dbt.md#5-tests) (S13), S9 reads the child's own `run_results.json`, and an error-severity test that fails inside `dbt build` holds the run's results from binding in generations mode ([testing D8](testing-design.md#decided)); in place, dbt has already written the tested relation, so only the stored tables over it are held, and the node is named in `failed[]`                                                                                                                                                                                                                                      |
| S10 | **Schema-parameterized bindings, with deferral.** A binding's logical `#(pipeline) dbt=` references resolve against a schema chosen per package version or environment (e.g. `dbt_v8`), not a hard-coded one, and fall back to the serving schema for relations a version didn't rebuild. `dbt.schemaMode` chooses one shared schema or a schema per version. See [code moves forward, data stays put](#code-moves-forward-data-stays-put).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Per-version isolation: one version's dbt run never rewrites tables another version serves; promote switches schemas atomically                                          | **New.** Overlaps environment-resolved bindings for package variants. The mechanism's name waits for its design; it is not `target`, which stays dbt's own term (`dbt.target`). Until it lands, versions share one schema. Open in its design: a version records the schema each deferred relation resolved to, and a serving schema another version defers to is kept while any version that defers to it can still be promoted or rolled back to. With the [dbt child](dbt.md#3-where-the-data-lands) (S13): in place by default, where each dbt relation is an input with a contract ([inputs](inputs.md#2-contracts)); schema-per-run generations with an atomic swap are opt-in, only on zero-copy-clone warehouses (Snowflake, BigQuery, Databricks).                          |
| S11 | **Schema refetch scoped to changed tables.** Refetch only the relations a dbt run changed, not every table a package reads.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Fast, cheap pickup after each dbt run                                                                                                                                   | **New.** Today a reload refetches all of a package's schemas.                                                                                                                                                                                       |
| S12 | **Eject to dbt.** `malloy-pub dbt eject <source>` generates a dbt model from a Malloy source, rewrites the source to read it in the same change, and proves equal results with the reconciliation harness. It never overwrites an existing dbt model by name.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Logic moves both ways: down into the model when it needs to change fast, up into dbt when it hardens                                                                    | **New.** After P2 and S10. Needs a Malloy → SQL model generator (`PersistSource.getSQL()` already produces the bare SELECT).                                                                                                                        |
| S13 | **The dbt child.** Publisher runs Apache dbt-core as a [pipeline child](external-pipelines.md), the same way it runs dlt: a dbt run is part of a build, started on demand, by the standalone scheduler or by a host's control plane. A run builds the plan's injection points with their parents (ancestor snapshots excluded), selected on the command line as `--select "+fqn:<dotted fqn>" …` from the committed manifest (dbt has no `unique_id` selector, and a generated `selectors.yml` would replace the customer's own). `profiles.yml` is generated from the Publisher connection inside the child's private temporary filesystem only; dbt deps are vendored (the author commits `dbt_packages/` with its `package-lock.yml`; publish checks offline that the vendored tree matches the lock, and stores a hash of the tree, which a run verifies), so a run has no egress beyond the warehouse; a Postgres run's `threads` are a reservation from the session broker's build lane. It writes in place by default, and in schema-per-run generations only when opted in, on zero-copy-clone warehouses. The design is [dbt](dbt.md). | dbt runs without a separate orchestrator, and every `#(pipeline) dbt=` injection point is a plan entry, with a manifest entry and a "new data arrived" signal in the same shapes as every other built table | **New.** P6 (the child, standalone, in place), P7 (opt-in generations); hosted, it runs only in per-build runners ([build runner](build-runner.md#6-isolation)). Beside the external-run path (S6), not a replacement |

**Design rules that cut across the table:**

- **Logical references from the first release.** The importer writes logical dbt references
  (`#(pipeline) dbt=`, resolved per environment), never hard-coded schema paths, so S10 needs no
  migration of existing packages later.
- **dbt drift never blocks on its own.** `dbt-*` findings follow the [check format](check-format.md#codes)'s
  rule; a binding that breaks at load is refused per [inputs §5](inputs.md#5-serving-and-refusal). Deliberate ignores are committed in code, and a refresh never auto-commits
  changes to the model.
- **The upstream ladder.** A query → a Malloy source → `#(materialize)` → a dbt model, once logic
  has stabilised. S12 is the last rung.
- **New public API fields** (S3's `Package.dbt`, S6's `table-changes`, S7's `upstream_rebuilding`,
  S13's manifest-entry `dbt` fields) also go into the [`/api/v1` spec](publisher-v1.md).

### Code moves forward, data stays put

The pattern S10 implements, as teams on MotherDuck and other warehouses already run dbt:

- **Environments are separated by write target and credential, not by copying data.** Dev, CI and
  production each write to their own target (a database or schema) with their own credential, and
  the production credential never sits in a developer's environment file.
- **Production inputs are read read-only,** through shares or grants. Every environment reads the
  same upstream data in place; only its own target is writable.
- **A schema per version or pull request is the baseline.** A pull request builds into `ci_pr123`,
  a package version into `dbt_v8`, and promotion runs the same code against the next target.
- **Zero-copy clones and snapshots are optional optimisations,** where the warehouse has them
  (MotherDuck's `CREATE DATABASE … FROM`, Snowflake's clones, `dbt clone`): a clone seeds a version's
  schema cheaply, and a named snapshot gives rollback. S10 works without either.
- **It composes with deferral:** a version's schema holds only what it rebuilt, and reads the
  serving schema for the rest.

### The names

Public names for the dbt integration, fixed ahead of the code so nothing ships under a placeholder.

- **CLI** (package `@malloy-publisher/cli`, binary `malloy-pub`): `dbt import` (one generator,
  writing `contracts/` and `generated/`), `check` (the one front door for static checks: every family
  that applies, the dbt drift checks among them when a `dbt` block exists; it writes nothing, and
  there is no `lint`; it compiles offline once the injection points use the virtual form, where
  `publisher --check` compiles against real connections), `dbt check` (the same code path narrowed
  to the dbt checks), `dbt refresh --run-results <path> --environment <e> [--package <p>]
  [--run-started-at <time>]` (the last flag decided with S13),
  `dbt eject <source>`, `dbt exposures`, and `materialize --source <name...>` (repeatable, validated
  against the build plan). `--manifest`, `--semantic-manifest`, `--catalog`, `--select`,
  `--exclude`, `--connection` and `--package-dir` override the `dbt` block. The scaffolder takes
  `--dbt <project>`.
- **The `publisher.json` `dbt` block,** a closed key set: `dbt.project` (path to the dbt project,
  default `dbt`; the artifact paths default from it), `dbt.target`, `dbt.select`, `dbt.exclude`,
  `dbt.manifest`, `dbt.semanticManifest`, `dbt.catalog`, `dbt.connection`,
  `dbt.generated` (default `generated`; `dbt import` writes `generated/dbt/` beneath it, and its types
  to `contracts/<connection>.malloy`), `dbt.columns`, `dbt.docs`, `dbt.classification.metaKey`,
  `dbt.naming.prefix`, `dbt.naming.overrides`, `dbt.engine` (e.g. `"dbt-core@1.12"`, not `version`,
  which already means the package's semver), and `dbt.schemaMode` (S10). An unknown key warns
  `dbt-unknown-key`. Proposed with S13 (names pending sign-off): an engine key taking `child` or
  `external` ([dbt](dbt.md#1-two-ways-a-dbt-run-reaches-publisher)); the proposed `dbt.engine`
  collides with its meaning above, so one of the two meanings needs another name. A dbt source's
  cadence is set on its `#(pipeline) dbt=` source with the key freshness Decision 3 picks for a
  `#(pipeline) dlt=` source
  ([dbt §8](dbt.md#8-freshness-and-scheduling)), and there is no `dbt.schedule`.
- **In the model:** one annotation, `#(pipeline)`, shared with dlt (decided). It carries exactly
  one tool key per note, checked at load: `dbt="…"`, a dbt node's `unique_id`, which names the
  injection point's dbt node as a logical reference (`#(pipeline) dbt="model.shop.orders"`), or, for an
  ingest, `dlt="<sync>.<stream>"`. Keys every tool shares are defined once: the cadence key above
  and the `freshness.*` keys ([dbt §8](dbt.md#8-freshness-and-scheduling)), and the others the
  docs name as they are designed (names pending sign-off). It replaces the reserved, unread dbt
  and ingest routes (a code change reserves `#(pipeline)` and retires them with a rewrite
  hint). A `dbt=` note always sits on the source that reads the node, the injection point in
  [inputs](inputs.md): a `conn.table()::T` source from P2 ([interop proposal 10](semantic-interop.md#12-decided-proposed-and-open)), and
  a `conn.virtual('<unique_id>')::T` source in the virtual form. The handle follows
  [inputs §2](inputs.md#2-contracts)'s one rule: in the `conn.table()` forms it is the table path,
  and only in the literal `virtual()` form is it the `unique_id`. It never sits on the type, because a type names no producer. A type's fields carry
  Malloy types only: there is no `#(column) type=`, and `dbt import` writes none
  ([inputs](inputs.md#9-decided-and-open), item 4); dbt `meta.malloy.access` carries access from
  dbt.
- **API:** `Package.dbt { manifestHash, dbtVersion }`, `/status`'s `dbt.manifestHash`,
  `POST …/packages/{pkg}/table-changes`, and the serve-verdict reason `upstream_rebuilding`.
  Proposed with S13 (names pending sign-off): a manifest entry's `dbt { relation, runId,
  manifestHash }`, plus `generation` in generations mode
  ([dbt §4](dbt.md#4-plan-run-and-manifest)). Also decided with S13:
  `runStartedAt` on the `table-changes` body, the run's start for a caller with no
  `run_results.json`, required of any caller that is not dbt.
- **Codes:**
  - drift: `dbt-input-added`, `dbt-input-removed`, `dbt-relation-changed`, `dbt-column-added`,
    `dbt-column-removed`, `dbt-column-retyped`, `dbt-doc-changed`, `dbt-classification-changed`,
    `dbt-access-changed`, `dbt-pin-mode-changed`;
  - importer: the neutral family every front end shares, `import-generated-stale`,
    `import-metric-approximated` and `import-metric-skipped`
    ([semantic-interop](semantic-interop.md#2-one-neutral-model-many-front-ends), decision 11);
  - could not check (exit 2): `dbt-manifest-unreadable`, `dbt-manifest-version-unsupported`,
    `dbt-selector-unsupported`, `dbt-selection-empty`, `dbt-relation-name-refused`,
    `dbt-name-collision`;
  - publish and refresh: `dbt-relation-missing`, `dbt-upstream-run-failed`,
    `dbt-refresh-source-unknown`, `dbt-unknown-key`, and, decided with S13,
    `table-changes-run-start-missing` when a `table-changes` call carries neither
    `invocation_started_at` nor `runStartedAt`.
  - a run of the dbt child (S13, name pending sign-off): `dbt-manifest-stale`, when the run's parse
    does not match the version's committed manifest.
  - The `dbt-*` codes compare against dbt's own declaration (the manifest, the catalog, a run's
    results). At load, a binding checked against the relation it actually reads reports the shared
    `load-*` codes with `detail.provider: "dbt"`
    ([inputs](inputs.md#4-the-binding-check)).

## The importer

**Input:** `semantic_manifest.json`, MetricFlow's own contract, written by dbt-core 1.12 and
dbt-oss 2.x alike. It also reads `manifest.json` for docs and tests, and `catalog.json` for column
types. It does not read `osi_document.json` for dbt projects: dbt's converter currently loses
filtered and offset-derived metrics there.

**Architecture: one shared mapping, several front ends:** a neutral in-memory model, one mapping
to Malloy text, one coverage report, and reconciliation against the source system's own engine.
[Semantic-layer interoperability](semantic-interop.md#2-one-neutral-model-many-front-ends) describes
it for every front end. The dbt `semantic_manifest.json` front end ships first, because it is
lossless.

**Mapping:**

| dbt                           | Malloy                                                    |
| ----------------------------- | --------------------------------------------------------- |
| entities                      | `primary_key` + `join_one` / `join_many`                  |
| dimensions                    | dimensions                                                |
| simple metrics, with filter   | measures with a `{ where: }` filter                       |
| ratio and derived metrics     | measure expressions                                       |
| offset and cumulative metrics | views or window calculations                              |
| saved queries                 | views                                                     |
| conversion metrics            | a generated view, or flagged as unsupported with a reason |

**Output** (proposed in [interop §3](semantic-interop.md#3-every-import-emits-contracts)):
`contracts/<connection>.malloy` (a declared type, `<Relation>T`, per selected dbt node, types only)
and `generated/dbt/` (each node's `conn.table('…')::T` injection point, with a logical `#(pipeline)
dbt="<unique_id>"`, then the semantics), committed, which the developer's own files import and
extend (S2), plus the coverage report (`import-metric-approximated`, `import-metric-skipped`).
**Acceptance:** P1's reconciliation harness, run on the generated model, written as reconciliation
tests in the [testing design](testing-design.md)
([interop §5](semantic-interop.md#5-every-import-ships-reconciliation-tests)).

### How the 23 jaffle-shop metrics map (to verify in P1)

| Metric type                                                    | Count                  | Malloy shape                                                                                    | Risk                                                                       |
| -------------------------------------------------------------- | ---------------------- | ----------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| simple (incl. filtered: `new_customer_orders`, `large_orders`) | 17                     | a measure; filtered ones are `measure { where: … }`                                             | the name collides with its column ("Cannot redefine"): rename or alias     |
| ratio (`food_revenue_pct`, …)                                  | 2                      | a measure expression                                                                            | numerator and denominator filters must be applied separately               |
| derived (`revenue_growth_mom`, …)                              | 3 (one with an offset) | a measure expression; the offset one is a view with `calculate: lag()`, or a self-join by month | the offset one is not a measure, so it can't be reused freely; document it |
| cumulative (`cumulative_revenue`)                              | 1                      | a view with a running sum over month                                                            | bound the time range: dbt's time spine runs years past the data            |
| saved queries                                                  | 3                      | views                                                                                           | —                                                                          |

### Apache Ossie (formerly OSI) import and export (P2b)

It follows P2, behind the same mapping: an Ossie front end over `osi_document.json` (0.1.1 and
0.3), not used for dbt projects while dbt's converter loses filtered and offset-derived metrics, and
a lossy Malloy → Ossie export with a coverage report. The details, Ossie's gaps and when to revisit
Ossie as the default dbt input are in
[semantic-layer interoperability](semantic-interop.md#2-one-neutral-model-many-front-ends).

## Declared shapes: the binding to dbt, and hermetic tests

> Proposed since this section was written ([semantic-interop §3](semantic-interop.md#3-every-import-emits-contracts),
> proposals 9 and 10, not yet decided; 10 reverses this plan's earlier P4 timing): the shapes live in `contracts/<connection>.malloy`, named `<Relation>T`, with
> the injection-point source at the top of `generated/dbt/<node>.malloy`; there is no `bindings/`,
> and `dbt import` declares them from P2, not from P4. The text below is updated to match; its
> reasoning stands.

**A proposal; nothing in this section ships.** Malloy's `type:` statement and `::` operator exist,
behind `##! experimental.virtual_source`. Every annotation, directory, command and code this section
introduces is a sketch, and none of them is in [the names](#the-names) yet. The section refines three
parts of this plan: the column pins the importer writes (and the
binding-shape open question, now proposed), unit tests ([governance](#governance-tests-contracts-seeds)), and the typed default
behind override sources ([variance](#variance-per-tenant-compilation)).

### One declaration, three uses

A Malloy `type:` statement declares a relation's shape: column names and Malloy types, with
annotations on each column. A source reads a relation as that shape with `::`. Declared once per dbt
node, the shape does three jobs:

1. **The binding to dbt.** The shape is the contract between dbt and the model, and it is the column
   pin P4 asks for: `malloy-pub dbt check` diffs it against dbt's declaration with no warehouse.
2. **An offline compile.** Every file type-checks against declared shapes, so CI compiles the whole
   package with no warehouse and no credentials.
3. **Hermetic tests.** A test binds each shape to fixture rows instead of a relation and runs on the
   package's duckdb sandbox.

This section applies the [inputs](inputs.md) rule to dbt: the shape is an interface, the source
over it is the injection point, and `#(pipeline) dbt=` is the provider tag on that source. The shape
lives in `contracts/<connection>.malloy` and the source over it in `generated/dbt/`, from P2. The
source names its dbt node with `#(pipeline) dbt="<unique_id>"`, and the shape names no producer, so
a fixture, a dbt model or an ingested table can each implement it. The shape's fields carry Malloy
types only. A physical type (a bigint, a `decimal(10,2)`) has no place in the shape until Malloy
can declare it in a `type:`
([malloydata/malloy#3216](https://github.com/malloydata/malloy/issues/3216),
[malloydata/malloy#3330](https://github.com/malloydata/malloy/issues/3330)); `#(column)` keeps
only `compare=`, so `dbt import` writes no `#(column) type=`
([inputs](inputs.md#9-decided-and-open), item 4). The compiler carries a shape field's
annotations onto the source's column (probed). Because `#(pipeline) dbt=` sits on the source, the
model itself leads from each source to its dbt node, and S4, S10 and `dbt check` read it there.
(An earlier draft put the tag on the shape. A shape's own tag does not carry onto the source, and
the compiled model does not record which shape typed a source, both probed, so that placement
needed a sidecar.)

```malloy
// contracts/shop.malloy and generated/dbt/orders.malloy, shown together,
// written by `malloy-pub dbt import`, committed (sketch)
##! experimental.virtual_source
type: OrdersT is {
  order_id :: string,
  order_total :: number,
  ordered_at :: timestamp
}

#(pipeline) dbt="model.jaffle_shop.orders"
source: orders is shop.table('main.orders')::OrdersT
```

Hand-written files import `orders` and extend it, and stay unchanged whichever relation fills the
shape.

### The `virtual_source` assumption

**This assumption applies only to literal `conn.virtual()` handles.** Hermetic tests over
`conn.table()` do not rest on it: a test fixture is a binding for a `conn.table()` handle, resolved
first in a test run and compiled through the contract-backed connection
([inputs §3](inputs.md#the-resolution-order), [§8](inputs.md#8-how-publisher-builds-it)). For a
literal `virtual()` handle it is an assumption about Malloy that has to hold, and part of it does
not hold today. What the compiler does, read from Malloy's `TypedSource`
(checked against 0.0.442, the version main pins) and probed on DuckDB with
the example above:

- **`conn.table('x')::T` is a check, not a substitute.** The compiler still reads `x`'s columns
  from the warehouse: a table that does not exist fails the compile with the database's catalog
  error. It then refuses a column the shape declares and the table lacks
  (`user-type-field-missing`) or types differently (`user-type-type-mismatch`), and marks the table
  columns the shape omits `internal`. So the form above compiles behind the flag and pins the
  columns, and it loads, but it does not compile offline. A
  file that imports `orders` and extends it compiles without the flag.
- **`conn.virtual('h')::T` compiles from the shape alone.** A virtual source takes its columns from
  the shape, and the model compiles with no table. Turning a query into SQL needs a `virtualMap`
  entry (connection, then handle, then table path); without one the query fails to compile, and the
  entry may name a table that does not exist yet: a placeholder name yields SQL with no table behind
  it, so CI can prepare every query offline. Mapping the handle to a DuckDB table of fixture rows
  runs the query against them. Publisher already supplies a map for served copies
  (`buildVirtualMap` in `packages/server/src/service/materialization/serve/bindings.ts`).

So the literal virtual form of a binding is
`shop.virtual('model.jaffle_shop.orders')::OrdersT`. The importer emits both halves: the shape,
with no producer on it, and the source, which reads `shop.virtual('<unique_id>')::<shape>` and
carries `#(pipeline) dbt=`, which `dbt check` diffs against the manifest. The handle is the
`unique_id`, and the tag's value equals it. A `unique_id` is unique across the project, so handles cannot collide in the
per-connection `virtualMap`, as a bare name like `orders` could. Publisher resolves the handle by
[the inputs resolution order](inputs.md#the-resolution-order): a fixture in a test run, then the
package's own `#(pipeline) dbt=` provider, which maps it to the dbt relation for this environment (a
candidate mechanism for S10, whose design is still open), then the environment's bindings. An
environment binding of a handle the package's `#(pipeline) dbt=` provides is a load error,
`load-virtual-source-bound-twice`
([inputs](inputs.md#the-resolution-order)). That form needs four more things, none built yet:

- **A policy for the flag.** Package files already accept `##!` flags (the bundled examples use
  `##! experimental.givens`), and a flag does not cross an import (probed for materialization v2),
  so each generated and contracts file sets its own. Shipping generated files behind the flag is
  proposed ([interop proposal 10](semantic-interop.md#12-decided-proposed-and-open); see [risks](#risks)).
- **One virtual map per compile, merged.** Publisher already builds its own `virtualMap` for each
  compile that reads a stored table: the served copy, the addressing compile and the generated files
  (`serve/served_copy*.ts`, `plan/addressing.ts` and `text/generated_files.ts` under
  `packages/server/src/service/materialization/`, and `package_load/served_copy_compile.ts`). The dbt handles must be merged into every
  compile path that passes a map, or a compile over a binding fails with "No virtual-map entry".
- **A load check Publisher owns.** Malloy never checks a virtual source against its real table: the
  compiler takes the shape on trust. Publisher must compare the columns of the relation it reads
  with the shape at load, in the load worker
  ([inputs](inputs.md#4-the-binding-check)), or a drifted relation fails at query
  time instead.
- **A fixture on another connection.** Fixtures live on the duckdb sandbox, while `shop` is a
  warehouse connection, so a test maps the handle to a DuckDB table, and Malloy writes DuckDB SQL.
  Whether a model compiles unchanged across that change of dialect is the dialect-fidelity limit
  below, and unprobed ([inputs](inputs.md#appendix-d-publisher-work-and-malloy-asks), I15).

Binding by `unique_id` is Publisher's mapping, from handle to relation, not Malloy's; Malloy only
needs the handle to be an opaque string, which it is (the probe used `model.jaffle_shop.orders`).
The order follows from all this: P2 writes the `conn.table()::T` form, which compiles behind the
flag ([interop proposal 10](semantic-interop.md#12-decided-proposed-and-open)); and the literal virtual form comes once the four hold. Tests over `conn.table()` handles wait on none of them.

### Who fills a shape

Each row is a provider in [inputs](inputs.md#providers). A
provider tag sits on the source that reads the shape, never on the shape.

| Producer                 | How it is named (sketch)                                                                                | Where the rows live                                                   | Open source |
| ------------------------ | ------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- | ----------- |
| A dbt node | `#(pipeline) dbt="…"` on the source; its handle is the table path in the `conn.table()` form, and the `unique_id` only in the literal `virtual()` form | the dbt relation, in place; the schema resolves per environment (S10) | yes         |
| A plain relation         | no tag: `conn.table('schema.orders')::OrdersT`, or a virtual handle the environment binds          | in place                                                              | yes         |
| A fixture, in tests only | a file per handle, `tests/fixtures/<set>/<connection>.<handle>.csv`: `shop.analytics.orders.csv` for `shop.table('analytics.orders')`, and `shop.model.jaffle_shop.orders.csv` only for a literal `shop.virtual('model.jaffle_shop.orders')` | the package's duckdb sandbox                                          | yes         |
| A sync stream            | `#(pipeline) dlt=` on a `virtual()` source whose handle is `<sync>.<stream>`                                    | the sync's load schema in the lake, as table `<sync>.<stream>`        | yes         |

A plain relation needs no tag of its own: `conn.table()` already says which relation it is, and a
tag named for binding would clash with [materialization](materialization.md), where "binding" and
"bound table" mean a stored table serving a materialized source. There is no `bindings/` directory:
the shapes live in `contracts/` and the injection points in `generated/`.

A column's physical type is not declared in the model until Malloy can declare number kinds and
decimal precision in a `type:` itself; then the type carries it, with one mapping per dialect
(numeric scale, collation, unconstrained numerics) that should be shared with the rules for
[stored column types](materialization.md#stored-column-types-follow-the-model-not-the-warehouse).

A sync stream is planned, not built: `#(pipeline) dlt=` is proposed (dlt ingest is planned for 0.28.0,
#2687), and `#(pipeline)` is a reserved route that nothing reads yet (it replaced the reserved `ingest` and
`dbt` routes, which now fail the load as retired). Its connector (a dlt source file, its settings and a
write-only secret) lives on the `sync` connection, like any connection's; the
[ingest design](ingest-design.md) (#2476) has since made a sync a field of its environment, `syncs`.
The tag sits on the `virtual()` source it provides, not on a type: several pipelines
may ingest the same shape, and the tag is what injects this pipeline's data into this source. It
takes no `into=`, because the handle names the table: `shop.orders` is sync `shop`, stream
`orders`, landed in the sync's load schema of the catalog `lake` reads. It does not select fields
with `except:` either. The type picks the fields: a column the stream carries and the type does not
declare is never landed, so a personal field such as an email cannot reach the lake by being left
off a list.

```malloy
##! experimental.virtual_source
type: OrdersT is {
  order_id :: string,
  amount :: string,
  status :: string,
  created_at :: timestamp
}

#(pipeline) dlt="shop.orders" freshness.window="1h"
source: orders is lake.virtual('shop.orders')::OrdersT
```

`freshness.window` is the author's cadence as the ingest design has it today; its spelling and
meaning are pending the annotation pass across freshness and schedules, so this sketch does not
settle it. Ownership is one package per sync, decided by the ownership marks on the sync's tables
([inputs](inputs.md#ownership)). The ingest checks the staged rows against `OrdersT` before it
commits, so a stream that drifts from the type fails that run and never lands in the table readers
see.

**Ingest and the type** (decided). The type steers dlt: an ingest passes the type's declared
columns and Malloy types to dlt as column hints, so the table is created in the declared types from
the first run, and a mismatch stops the run. The mapping and the two guards (dlt's
`data_type: "freeze"` contract, and the check before commit) are in
[inputs](inputs.md#9-decided-and-open), item 2. There is no `#(column) type=`.

**Ingest, integer ids and money** (decided). A `number` cannot hold every bigint or decimal
exactly. Since an ingest creates its table, it can do better. Until Malloy carries integers and decimals exactly, an integer id that may exceed 2^53, and a
money amount that must stay exact, are declared `string`, as `order_id` and `amount` are above, and with the
column hints they land as strings (this is for tables an ingest creates; a dbt relation's
columns are dbt's). A string loses nothing for an id, which is compared and joined,
never added, and a silently wrong id or amount is the worst kind of wrong answer. The cost: switching back once Malloy is fixed is a column-type
change, so the table needs a rebuild or a migration, and until then a join to an integer id, or
arithmetic on an amount, needs a cast.

### The binding checks

| Check                  | Compares                                                                                                                                                                                        | Runs                                    | Codes                                                                                                                                                                                                                                                                                                                                               |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `malloy-pub dbt check` | the shape against dbt's declaration: `manifest.json` contract columns and `data_type`; `catalog.json` where no contract is enforced, with a warning that those types are observed, not declared | CI, no warehouse                        | the `dbt-column-*` drift codes in [the names](#the-names); `dbt-contract-not-enforced` (warn, proposed)                                                                                                                                                                                                                                             |
| load                   | the shape against the real columns of the relation it reads | Publisher load, in the load worker, and `publisher --check` | the shared [inputs](inputs.md#4-the-binding-check) codes with `detail.provider: "dbt"`: `load-type-field-missing` for a missing column, `load-type-field-mismatch` for a changed one, `load-type-field-precision` (a warning) for a declared `number` over a bigint or a decimal beyond 2^53, `load-table-missing` for a missing relation, in every form. A `conn.table()::T` source compiles through the contract-backed connection, so a mismatch is never a compile error: Publisher's binding check reports it, and the source is refused whole, with everything that depends on it ([inputs](inputs.md#5-serving-and-refusal)) |
| test                   | the shape against each fixture | CI, no warehouse | proposed `fixture-*`, from the [testing design](testing-design.md) |

Each check has one code family. `dbt check` and S4 compare the shape against dbt's own declaration,
so they report `dbt-column-*`. The load compares it against the relation it actually reads, and
there a dbt binding reports the same `load-*` codes as every other provider, with
`detail.provider: "dbt"`; Malloy's own codes appear only in the finding's `detail`. This reverses
the earlier rule in this plan that a dbt binding always reports `dbt-column-*`, whichever check
found it, and it drops the `shape-*` family proposed for shapes no dbt node fills: a plain relation
reports the same `load-*` codes. S4's manifest-at-publish
validation and P4's drift gate both compare against the shape, so this table is where they meet. A
mismatch is a finding with a code, never a query that answers something unexpected.

**Pin mode and the shape.** Read as this proposal reads it, `dbt.columns` chooses which columns a
binding pins, and `dbt-pin-mode-changed` reports a change of that choice. With a shape, the choice
is which columns the shape lists. A column the shape omits is not dropped: the compiler marks it
`internal`, so it stays usable inside the source's own definitions and drops out of the published
surface. Changing the pin mode therefore changes what callers can query, which is why it is a drift
finding and not a silent regenerate. Proposed: every column in the dbt contract (or `catalog.json`)
by default, and a narrower mode that lists only the columns the model reads.

### Tests (sketch)

Tests are designed in [the testing design](testing-design.md), which supersedes both the sketch that
stood here and the unit-test paragraph in [governance](#governance-tests-contracts-seeds): the
`#(test)` tag, fixture sets named for their handles, expected results, where a test runs, and the
settled syntax ([its appendix](testing-design.md#appendix-consistency-across-dbt-extracts-and-testing)).
This roadmap keeps only the comparison with dbt below.

### Against dbt's testing today

As dbt documents it in December 2026; re-verify with each dbt release, like the toolchain pins:

- **Unit tests** (`unit_tests:` with `given` and `expect`, as dict, csv, sql or fixture files) run
  in the warehouse: dbt rewrites the model with the fixture rows as CTEs. Upstream relations must
  exist so dbt can read their column types (hence `dbt run --empty` first), and only SQL models in
  the current project are covered. Local execution (`compute: local`, DuckDB inside dbt 2.x) sits
  behind `DBT_ENGINE_EXPERIMENTAL_LOCAL_UNIT_TESTS`, for Snowflake and BigQuery projects only, and
  is described as alpha or beta.
- **`--empty` builds** run every model on zero-row inputs, which proves the SQL runs and the shapes
  line up, in the warehouse.
- **Model contracts** (`contract: enforced`, every column's `data_type`) are checked when the model
  builds, so also in the warehouse.
- **Fusion static analysis** needs source schemas for column-level checks: `strict` mode downloads
  them from the warehouse and `baseline`, the default, skips them. Fully offline column typing is not
  documented.
- **Data tests** run against real data, and **MetricFlow** has no unit tests: metrics are tested by
  querying the warehouse.

So dbt's tests have hermetic data but not hermetic compute or schema: every option needs a warehouse
connection, except an experimental local mode on two platforms.

|                    | dbt                                                      | Malloy and Publisher (proposed)                                                                  |
| ------------------ | -------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| Compile in CI      | needs the warehouse for column types, or skips them      | offline against declared shapes, every file and query (the virtual form)                         |
| Where tests run    | the warehouse; local mode experimental, on two platforms | DuckDB in-process; `--warehouse` reruns the same test on the warehouse connection                |
| Fixture schema     | read from the live upstream relation                     | the declared shape; a fixture that does not match is a finding                                   |
| What can be tested | SQL models                                               | sources, joins, measures and views, access rules, materialization routing                        |
| Join fan-out       | not tested                                               | each measure over a join checked against the base                                                |
| Expected results   | literal rows                                             | literal rows, or a golden file reviewed in the pull request                                      |
| Fixture size       | every test lists its rows                                | a default set per shape, per-test overrides, generated rows                                      |
| Agents             | —                                                        | the eval loop (the `eval-loop` skill) can score an agent's answer against the same fixture world |

### Limits

- **Dialect fidelity.** DuckDB is not Snowflake. Dialect-specific functions, collation and
  `connection.sql()` sources prove themselves only under `--warehouse`. The sandbox run should say
  which tests touched dialect-specific expressions.
- **Contracts are optional in dbt.** Without `contract: enforced`, the shape is checked against a
  `catalog.json` snapshot, and `dbt check` warns and nudges towards contracts.
- **`virtual_source` is experimental Malloy,** and the literal `virtual()` form depends on the
  assumption [above](#the-virtual_source-assumption); hermetic tests over `conn.table()` do not.
- **Semantics still map separately.** A shape covers columns; metrics and entities still map
  through `generated/`, as [the importer](#the-importer) describes.

## The Snowflake semantic-view track

A second track on the same core; [semantic-layer interoperability](semantic-interop.md) ties it to
the other front ends and adds a parallel Databricks metric-view track (MV1–MV3). Semantic views are
database objects, not a pipeline, so none of
the dbt developer loop applies (no project in the package, no run hooks, no eject). What is shared is
the neutral model, the mapping, the coverage report and the reconciliation harness.

- **A semantic-view import is the Ossie front end plus a small Snowflake profile,** not a third front
  end. Snowflake's Ossie export (Preview; `SYSTEM$READ_OSSIE_YAML_FROM_SEMANTIC_VIEW`, see
  [semantic-interop §2](semantic-interop.md#2-one-neutral-model-many-front-ends)) speaks 0.1.1, and it drops as-of and range joins and
  omits data types. The profile fills those from the document's `SNOWFLAKE` custom extension, or
  from `DESCRIBE SEMANTIC VIEW` / `GET_DDL` where the extension does not carry it, and flags
  anything it can't.
- **No direct converter** between MetricFlow and semantic views exists to build on.

| Step | What                                                                                                                          | Value                                                                                                                                                                                                                                                             |
| ---- | ----------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SV1  | **Import** a semantic view → Malloy, through the Ossie front end plus the Snowflake profile                                   | An existing Snowflake semantic model gains nesting, governance, MCP and materialization                                                                                                                                                                           |
| SV2  | **A reconciliation backend** that checks every imported metric at its total and its time grain, plus a capped sample of its dimensions with the untested slices reported ([semantic-interop proposal 13](semantic-interop.md#12-decided-proposed-and-open)), against Snowflake's own `SEMANTIC_VIEW(...)` query (written as reconciliation tests, [semantic-interop §5](semantic-interop.md#5-every-import-ships-reconciliation-tests)) | Golden numbers from Snowflake's own engine, proving the mapping before export ships                                                                                                                                                                               |
| SV3  | **Export** Malloy → `CREATE OR ALTER SEMANTIC VIEW` (or an Ossie document; the form is open, [semantic-interop §7](semantic-interop.md#7-export)) | Author, govern and test the model in Malloy, and distribute it to the tools that read semantic views. **Malloy's access controls (givens, `#(authorize)`, `#(access_filter)`) do not travel**; the export docs say so and recommend Snowflake row access policies |
| —    | **Query through a semantic view** from Malloy                                                                                 | **Not viable:** queried by name (`SELECT … FROM <view>` with `AGG()`), a semantic view allows no joins, window calls or `QUALIFY` ([querying](https://docs.snowflake.com/en/user-guide/views-semantic/querying)), so Malloy's SQL would be rejected; the `SEMANTIC_VIEW(...)` clause can sit in a join or a CTE ([the clause](https://docs.snowflake.com/en/sql-reference/constructs/semantic_view)) but returns one fixed grain, not a source whose measures re-aggregate. A docs recipe at most                                                                                                         |

**Example:** Snowflake's TPC-H sample semantic view, imported and reconciled number by number. It
needs a Snowflake account, unlike the zero-credential dbt example, so its CI is an opt-in job.

**Sequencing:** SV1 with P2b, since it shares the Ossie front end; SV2 alongside it; SV3 after.

## Phases

Phases with dependencies only. The critical path is **P0 → P1 → P2 → P5**. P3 runs alongside P2;
P4 follows. The Snowflake track follows P2b. P6 to P8, the [dbt child](dbt.md), follow S6 (P3),
since the child feeds the same core.

**P0, decisions and housekeeping.** No code.

1. The shared check result format and the new public names: settled. The format lives in
   [`docs/check-format.md`](check-format.md), which `publisher --check` and the CLI both cite.
2. Done (#2062): the CLI is published as `@malloy-publisher/cli`, binary `malloy-pub`, released in
   lockstep with the server by the release workflow.
3. Ask dbt Labs to merge jaffle-shop's license; until then, clone at setup.
4. Find out why the earlier jaffle-shop example PR (#1042) was closed before reusing its mapping
   table and field pitfalls.

**P1, the example by hand.** No new Publisher code.

- `setup.sh`, plus a hand-written Malloy package over the jaffle marts covering all 23 metrics. Each
  metric is a measure, or a view where it must be: offset, cumulative and median metrics can't be
  measures.
- The reconciliation harness runs each metric through `mf query` and through Publisher's REST, and
  diffs them, for configuration A and configuration B. The harness is written as
  reconciliation tests run by the test runner, with `mf query`'s answers captured as expected
  values ([interop §5](semantic-interop.md#5-every-import-ships-reconciliation-tests)).
- Configuration B: the `customers` mart and the dashboard grains as `#(materialize)` / `#(rollup)`,
  a dbt selector that excludes the moved models, and the governance layer.
- `showcase.malloy`.
- **Exit criteria:** a clean clone, `setup.sh` and `npm start` give a served package, with zero
  reconciliation diffs, or each one explained.

**P2, the importer** (`malloy-pub dbt import`, and as an MCP and skill path), with S1–S3.
**Acceptance:** the P1 harness on the generated model.

**P2b, Ossie import and export,** behind the same mapping. **SV1 and SV2** join here.

**P3, the developer-loop plumbing, plus the sync primitives:**

- `malloy-pub materialize --source` in the CLI;
- `table-changes` and `malloy-pub dbt refresh` (S6), and scoped refetch (S11);
- give the shipped `publisher --check` (#1934) the shared format (`--check-format`, the JSON document);
- the scaffolder's `--dbt` flag;
- manifest-at-publish validation (S4), lineage mapping (S5) and run consistency (S7);
- `malloy-pub dbt exposures` (S8);
- `#(doc)` from the manifest.
- **Follow-up: MotherDuck read scaling.** Accept a MotherDuck read-scaling token on the `motherduck`
  connection, which routes queries to a pool of read-only replicas, with a per-user `session_name`
  (from the caller's identity) so each user stays on one replica for cache affinity. The replicas
  are eventually consistent and can trail the writer by minutes, so a replica read can see a table
  older than the one a build or `dbt refresh` just wrote. Reads that must see a just-finished build
  (the post-build contract check, `table-changes`, served-equals-live checks) keep the read-write
  token, and a freshness verdict never treats a replica read as proof that a table is current; the
  docs state the lag.

**P4, drift with column pins.** **A dbt `BIGINT` column** (decided): the general rule in
[inputs](inputs.md#9-decided-and-open) (item 6) applies. Until Malloy can declare a bigint and
decimal precision ([malloydata/malloy#3216](https://github.com/malloydata/malloy/issues/3216),
[malloydata/malloy#3330](https://github.com/malloydata/malloy/issues/3330)), a `number` pin over a
`BIGINT`, or over a decimal beyond 2^53, is accepted with the warning `load-type-field-precision`
(`detail.provider: "dbt"`), in every form: values beyond 2^53 are rounded when read through Malloy,
as they are for every bigint read through Malloy today. The `conn.table()` pins below compile
through the contract-backed connection, so Publisher's binding check issues the warning there too
([inputs](inputs.md#4-the-binding-check)). Ids known to be that large, and exact money,
are declared `string` where the table is ingested. Every other mismatch is still refused as
`load-type-field-mismatch`. `malloy-pub dbt import` writes a declared type per selected model
from P2 ([interop proposal 10](semantic-interop.md#12-decided-proposed-and-open)); P4 keeps those column pins in Malloy types only (no `#(column) type=`
until Malloy can declare number kinds and decimal precision in a `type:`), and `malloy-pub dbt check` becomes a full
regenerate-and-diff drift gate, so schema drift stays a reviewable file diff, reported with the
`dbt-*` drift codes. A pin is a
[declared shape](#declared-shapes-the-binding-to-dbt-and-hermetic-tests) per node in the `conn.table()` form, which
`dbt check` compares with the manifest offline (the [binding checks](#the-binding-checks)); it needs
the experimental `virtual_source` flag in generated files (see [risks](#risks)). dbt tests as signals (S9) land with it. Production teams need it; the
example does not.

**P5, the launch.** Drafted after P1, published once P2 ships, so "one command" is true.

**Later:** S10 (its own design item, and the precondition for per-version isolation), then S12
(eject to dbt), and SV3. `malloy-pub test`'s fixture and data runs (the testing design's T1 and
T2) are hermetic over `conn.table()::T` sources: a fixture is a binding for the handle, compiled
through the contract-backed connection ([inputs](inputs.md#the-resolution-order)). A fixture of
another dialect than the source's depends on the dialect-rebind probe, inputs' I15. Only literal `virtual()` handles, in the offline compile against
[declared shapes](#declared-shapes-the-binding-to-dbt-and-hermetic-tests) and in the testing
design's T3, wait on the [`virtual_source` assumption](#the-virtual_source-assumption), which also
bears on S10.

**P6, the dbt child, standalone, in place** (S13). The `-dbt` image variant and the
[child contract](external-pipelines.md#2-the-child-contract) shared with dlt; the engine key;
`profiles.yml` generated from the connection; vendored deps checked against their lock and hashed at publish;
the parse check (`dbt-manifest-stale`); a plan entry per `#(pipeline) dbt=` injection point, and `dbt build`
of those nodes with their parents through command-line `+fqn:` selection, ancestor snapshots
excluded; a per-node contract
check as each node finishes; run status and manifest entries from `run_results.json`; one "new data arrived" batch at the
run's end; `dbt test` inside `dbt build` holding the results from binding in generations mode (in
place the tested relation stays written, only the stored tables over it are held, and the node is
named in `failed[]`); snapshots kept as primary
data; Postgres `threads` against the session broker's build lane. Depends on S6's core (P3). Hosted,
it runs only in per-build runners, after the dlt runner's prerequisites
([build runner](build-runner.md#6-isolation)).

**P7, opt-in generations** (S13 with S10). Schema-per-run generations with an atomic swap, on
Snowflake, BigQuery and Databricks only; `dbt clone` carries forward unselected and incremental
nodes (a zero-copy clone on these warehouses, though shallow on Databricks; pointer views
elsewhere), with each generation's artifacts kept as the next run's `--state`; Publisher owns
`state:` and `--defer`, cloning or deferring, never both; stable alias views for outside readers; stored Malloy tables over dbt outputs built and bound
in the same run. Depends on P6.

**P8, future: dbt into the managed lake.** dbt-duckdb writing into the destination's DuckLake
catalog, its outputs landing as lake generations on the ingest path, with a lake-only identity
([dbt, future work](dbt.md#future-work)). Depends on P6 and the ingest design.

## Beyond P5: moving the seam

The decomposition guide is a snapshot. Each closed gap in the scoring table moves a row of it from
"stay in dbt" towards "can move", one mart at a time, with dbt running below throughout.

### Governance: tests, contracts, seeds

The design requirements come from teams whose test suites made the layer work: _severity is a
routing decision_ (fail where the model owner owns the fix, such as grain violations and model
drift; warn where the data owner does, such as source gaps; a permanently red gate stops being
read); _scope counts to the actionable subset_, so a number means "entities affected now"; and _the
warn stream is a product surface, not logs_, landing where an analyst agent retrieves. Contracts
become typed, named checks at both edges of the model: upstream, binding sources validated against
the warehouse schema; downstream, view output spaces held stable for the dashboards and agents
consuming them. Both start in `malloy-pub check` and graduate to publish-time enforcement. Seeds need
one mechanic: pushing a package CSV into the connection the marts are read on, as a managed table,
so it can join the marts it enriches. For a mart extracted into DuckLake, that mechanic exists: a
table PUT copies the CSV into the catalog the managed connection reads, beside the extract (the join
is not yet tried). For a mart read in the warehouse, a managed, content-addressed seed table is
still new.

Part of this has already shipped, and data tests should land in the same shapes:
[`#(carries)`](classification.md#carries-the-classes-an-entry-point-may-expose) as a downstream
contract in policy terms; the [compliance review](compliance-review.md) as a policy check in CI;
package warnings with a stable code, severity and subject, plus the serve verdict; and
`compile_model` at `package` scope as the pre-merge gate.

Unit tests are separate and cheaper, and
[declared shapes](#declared-shapes-the-binding-to-dbt-and-hermetic-tests) proposes them: fixture rows
bound to each declared shape, run on the per-package duckdb sandbox, through the same rebinding of a
shape to a relation that package variants and override sources would use. Its [limits](#limits)
cover dialect fidelity.

### State: SCD2 as a realization mode

The incremental machinery already provides most of the write path. Two things are new. **A history
write path:** close-out plus insert with validity columns and a current-row marker, supporting a
timestamp strategy and a check strategy, plus hard-delete close-out. **Lifecycle exemptions:** a
history table is primary data, not a cache, so a definition change carries history forward or
refuses rather than rebuilding from current state, collection never reclaims the only copy, and
retention is a stated posture. Both land in the open-source Publisher, which already owns the
incremental ledger. The footing exists: a reclaim never drops a table at an author's `name=`
(outside `scope: "version"`) and lists each table it keeps, every database table a build writes
carries its package's ownership mark, and stored tables are keyed by content address
([whose table it is](materialization.md#whose-table-it-is)).

### Staging: SQL sources now, language later

- **Lane A, platform:** `connection.sql()` sources as the staging idiom. They are already
  persistable, so lifted staging SQL gains content addressing, scoped reruns and rollback. A
  `.sql()` source is query-shaped, so it can also be copied into a managed DuckLake database as an
  [extract](extracts.md) (`#(extract) into=`) from any origin an extract reads. One
  spike first: confirming that build-plan edges arise between SQL sources, so a pure-SQL staging DAG
  builds in order. Nothing on main shows such an edge yet.
- **Lane B, language:** in measured-usage order, **set operations** first (multi-source entities,
  taxonomy unpivots and past/future splits are all `UNION ALL`), then **correlated table functions**
  (per-row date explosion), then **non-linear pipelines**, then **expression-level macros**, then
  quality-of-life (a `QUALIFY` equivalent, richer ordering, function breadth).

### Variance: per-tenant compilation

- **Package variants:** one authored package, many compiled subsets. Capability flags are declared
  per environment or tenant, and a variant contains every model whose import closure the enabled
  bindings satisfy, so the model set is derived, not configured. It fails closed, and
  environment-resolved bindings make the dev→prod dataset swap configuration (shared with S10).
- **Package dependencies and override sources** (on ice, with every cross-package reference;
  see [inputs](inputs.md#the-resolution-order)): a package declares a versioned dependency on
  another, resolved through a lockfile, so a conformed model is published once and consumed by many
  tenant packages; a shared package declares a typed default source (a
  [declared shape](#declared-shapes-the-binding-to-dbt-and-hermetic-tests)) and the consumer binds its own
  relation to it. This is dbt's macro-override pattern at the source level.

A thin per-tenant compile step likely survives every version of this plan; the goal is that
Publisher does it from declarations.

## Non-goals

- **Total conversion.** dbt keeps the work it is better at: Python and ML transforms, its
  package ecosystem, the heaviest staging. The boundary is a per-layer choice, and it never reaches
  zero.
- **Absorbing your control plane.** Tenant registries, infrastructure-as-code and promotion policy
  stay yours. Publisher consumes their outputs and provides the hooks.

## Risks

- **The jaffle-shop license.** Mitigated by cloning at setup, with our own models as the fallback.
- **Spec and dbt 2.x churn.** Pin dbt and MetricFlow versions in the example, and re-verify each
  release.
- **Interchange fidelity.** Ossie 0.3 is still breaking, and dbt's Ossie converter loses semantics.
  Read `semantic_manifest.json` for dbt, and treat Ossie as P2b.
- **Generated files behind an experimental Malloy flag.** Declared shapes need
  `##! experimental.virtual_source` in every contracts and generated file the importer writes, from
  P2 ([interop proposal 10](semantic-interop.md#12-decided-proposed-and-open)), and an experimental feature can change or be withdrawn between Malloy
  releases. Mitigated by pinning Malloy in the example; the flag does not cross an import, so
  hand-written files stay flag-free.

## Open questions

Input welcome, especially from teams running dbt below Malloy in production.

- **Binding shape:** proposed in [semantic-interop](semantic-interop.md#12-decided-proposed-and-open)
  (proposals 9 and 10, which reverse this plan's earlier P4 timing): a [declared shape](#declared-shapes-the-binding-to-dbt-and-hermetic-tests)
  per node from the first import, and later its virtual form.
- **Selector surface.** Which subset of dbt's node-selection syntax matters in practice for choosing
  marts: tags, paths, groups?
- **Knowledge injection.** Does per-tenant documentation and synonym injection deserve a first-class
  package mechanism, or is splicing above matching source declarations the right level?
- **Manifest gates.** Feature-flag derivation needs a manifest with every input enabled; which
  build's manifest should it read?
- **Importer coverage.** Where is the line for conversion metrics and other constructs beyond which
  the answer is "model it natively"?
- **SQL-source dependency edges.** Do build-plan edges arise when one SQL source consumes another
  persisted source? This decides how much of `ref()` Lane A replaces.
- **Where tests are declared:** answered in [the testing design](testing-design.md), which tags
  `query:` statements in `*.test.malloy` files and leaves a `test:` statement for later.
- **Freshness objectives on one node:** moved to [freshness](freshness.md): the planned freshness design v1 keeps
  each table inside its window, and reports when each is next due.
- **Ossie as the default dbt input,** once 0.3 stabilises and dbt emits it.
