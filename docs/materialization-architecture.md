# Materialization architecture: the shared runtime contracts

> **Status: mostly built.** Eight of the eleven divergences it found were removed in 0.25.0 (one
> plan, one run walk, one verdict list, one freshness rule; see [Known divergences](#known-divergences)), and three
> are kept with their mechanism as the reason. Decision 2, the pipeline origin kind, was decided on
> 2026-12-17 and is planned, not built: dlt ingest in [its release](publisher-v1.md#which-release-each-piece-ships-in), the kind in `api-doc.v1.yaml` before
> `/api/v1` ships ([publisher-v1 step 4](publisher-v1.md#step-4-ship-apiv1)), and dbt once the dbt child exists.
> This page names the runtime contracts every
> table Publisher builds goes through, and points at where each is defined today. It records one
> principle the maintainers hold, and lists where today's code departs from it as open findings. It
> invents no design: what is not cited is open.
>
> Here a **contract** is an API shape between Publisher and a host or a client (a plan entry, an
> instruction, a run, a manifest, a status, a serve verdict), not a table's input, output or column
> contract ([inputs §1](inputs.md#1-the-rule-and-its-terms)). Who decides which table a source reads is
> in [bindings](design/bindings.md).

## The principle

Every built table uses the same plan entry, instruction, run, manifest, status, scheduler, and
ownership and reclaim. That holds for a `#(materialize)` source, view or named query, a `#(rollup)`,
an `#(extract)` generation, and the
[external pipelines](external-pipelines.md) once they land: ingest (dlt) and dbt run by Publisher
(both proposed), one origin kind with a `runner` of `dlt` or `dbt`.
Anything kind-specific in one of those runtime contracts is a finding, to be removed or justified;
a pipeline's runner-specific fields sit under the runner's own key (for dbt, a manifest entry's
`dbt { relation, runId, manifestHash }`, [dbt §4](dbt.md#4-plan-run-and-manifest)).

A difference that follows from a mechanism, not from a kind, is a stated reason, not a finding:
where a table lives, write-once generations and their retention, and never being answered live. It
is written as a property of _generational_ or _never-live_ tables, so an ingest or a dbt
generations mode that shares the mechanism shares the rule.

An `#(index)` is not a built table: it is derived state in a replica's retrieval store, with no
address, generation, ownership mark or reclaim. It reaches these contracts only through the plan's
`indexes[]`, whose `readsSourceEntityIds` names the tables a run could change under it
([re-embedding dimensional indexes](materialization.md#re-embedding-dimensional-indexes-after-a-run)).

A review of this page is invited from the author of the [ingest (dlt)](ingest-design.md) design, whose tables would be
the next kind to go through these contracts, with dbt beside them.

## The contracts

### Plan

What a version would build, and what it refuses. Defined today by:

- v0 `BuildPlan` and `PersistSourcePlan`, v1 `BuildPlan` and `BuildPlanEntry`
  ([api-doc.yaml](../api-doc.yaml), [api-doc.v1.yaml](../api-doc.v1.yaml));
- [materialization](materialization.md#retiring-tables-the-plan-no-longer-lists): `sources`,
  `refusedSources`, `omittedSources`, `omittedFiles`, and when a plan is complete;
- [extracts](extracts.md#the-build-plan): an extract's entry, `ExtractPlan`, `neverLive`, its
  freshness window and max;
- [inputs](inputs.md#appendix-b-where-bindings-and-contracts-must-reach): build plans under
  bindings, where different bindings give different build ids.

### Instruction

What a host asks one run to build. Defined today by:

- v0 and v1 `BuildInstructions` and `BuildInstruction`, and `ExtractInstruction`;
- [materialization](materialization.md#every-build-is-strict): an instructed source ends in
  `entries` or `failures`; [driving it from a control plane](materialization.md#driving-it-from-a-control-plane):
  `reseed`, `forceRefresh` and stable names for incremental sources;
- [extracts](extracts.md#building-a-generation): the generation and table name on an extract's
  instruction;
- [build runner](build-runner.md): a Publisher started for one instructed build (its `role: build`
  process ships in 0.26.3; the rest is proposed).

### Run

One build: its states, trigger, cancellation, and the slot it holds. Defined today by:

- v0 `Materialization` and `MaterializationStatus`, v1 `Run` and `RunStatus`;
- one walk of the run's build graph (`materialization/run/run_walk.ts`): every table, whatever
  its kind, after every table of the run it reads, each built by its mechanism's builder (stored
  or extract); a cancel stops the walk before its next table of any kind;
- [build a materialization](materialization.md#build-a-materialization): states, the auto-load,
  cancellation, one active run per slot;
- [package versions](package-versions.md#materializations): per-version slots;
- [publisher-v1](publisher-v1.md#concurrency-and-leases): run leases (proposed).

### Manifest

What a run built, bound by the replicas that serve it. Defined today by:

- v0 `BuildManifest` and `ManifestEntry`, v1 `RunManifest` and `ManifestEntry`;
- [freshness](materialization.md#freshness-a-window-and-a-fallback): `dataAsOf`, the one freshness
  fact an entry carries (the window, fallback and bound are the declaration's alone);
- [extracts](extracts.md#manifest-entries): an extract's entry, `snapshot`, `upstreams`;
- [supplying the ledger yourself](materialization.md#supplying-the-ledger-yourself): `ledger`;
- [package versions](package-versions.md#bind-a-version-to-a-build-manifest): binding a manifest.

### Status

What one replica reports about what it serves. Defined today by:

- v0 `PackageServingState.serveVerdicts`, one verdict per table of every kind (since 0.25.0,
  extracts included), and the `/status` entry's `extracts`, an extract's generation detail; v1
  `VersionStatus.serveVerdicts`, the one list, each extract's row carrying its `ExtractStatus`;
- [the serve verdict](materialization.md#will-it-serve-the-serve-verdict) and
  [extracts per version](extracts.md#status-extracts-per-version);
- [inputs §7](inputs.md#7-the-read): the `…/inputs` read (built in 0.25.0, #2501), of which the
  extract rows are one filter.

### Serving verdict

Whether a query is answered from a built table, and why not. Defined today by:

- [the serve verdict](materialization.md#will-it-serve-the-serve-verdict) (`serves`,
  `awaiting_build`, `live`, and each reason), and
  [the path report](materialization.md#which-table-answered-a-query-the-path-report);
- [extracts](extracts.md#the-extract_-errors): an extract's `SOURCE_REFUSED` answers, told apart by
  their finding code;
- [inputs §5](inputs.md#5-serving-and-refusal): the rule that a source answers from its
  stored table within its bound, stale past its window, and, with no stored table satisfying its
  contract, live (a warehouse-backed source under `live`, with a healthy upstream) or refused (a
  warehouse-backed source under `refuse` or with a broken upstream, and an extract or ingest
  source);
- [freshness](freshness.md): freshness as built (0.25.0, and the declaration half of freshness
  design v1 in 0.26.0), and v1's planned run half.

In v1 the serve verdict is a row of `VersionStatus.serveVerdicts` (Decision 3).

## Policy over data (rule K-1)

A query reaches SQL in two layers, always in this order:

1. **Data binding** (per version). Which relation answers each source: the built table, the
   extract generation, or live. The pin decides it once per query, the same for every caller.
   It never carries a gate, a given or a filter.
2. **Routing.** The legs (served copy, persisted view or query, rollup, extract read, live)
   produce one runnable, together with the model it was compiled from (`graftScope`).
3. **Policy** (per caller). `govern()` grafts every `#(access_filter)` onto that same model,
   and holds the routed answer to live's gate set (`sameGateSet`, `proveGates`). It checks
   `#(authorize)` and the `#(carries)` ceiling.
4. **SQL generation.** It binds the givens, and the `virtualMap` or build manifest from step 1.

A data choice can change *which relation* a source reads, never *which rows* of it a caller sees.
That holds because every runnable that reaches SQL went through step 3.

The code enforces the order by type, not by convention. A compiled query becomes SQL in exactly
three modules, one per kind (`packages/server/src/service/`). A raw data file's row count is SQL
of Publisher's own, with no model:

| Kind | Made only by | Becomes SQL only in | What comes out |
|---|---|---|---|
| `CallerRunnable` | `QueryGovernor.govern()` | `query_execution.ts` | a caller's rows (`prepareAndRun`); that run's SQL (`preparedSQL`); `/compile`'s `sql` (`compiledSQL`) |
| `BuildRunnable` | `declaredBuild()` (an author's declaration, or a model's `BuildTarget`) and `QueryGovernor.governBuild()` (an extract's query routed over stored tables) | `build_statement.ts` | the SQL a build runs to fill a table and the checks it runs before writing (`buildSQL`, `buildPrepared`), a build target's key SQL and build SQL (`targetKeySQL`, `targetBuildSQL`), and a model's build targets (`buildTargetsOf`) |
| inspection (`CompileFacts`) | `compileFacts()` | `compile_facts.ts`, pure: it compiles and runs nothing | facts only, never SQL text: the result's shape, which tables the SQL reads, its digest, the build IDs it looks up, and a persistent struct's build ID (`persistBuildIdOf`). Through `readMetadata` (imported only by the extract binder and the collation reads), a describe's column types or a column's collation, typed so no row value can leave |
| a raw data file's row count | `rawTableFacts()`, over the file with no model | `raw_table_facts.ts`, imported only by `package.ts` | the count for the package's data-file listing, withheld when any model of the package carries a gate or did not compile |

- **Neither brand can generate SQL by itself.** Neither is assignable to a Malloy
  `QueryMaterializer`.
- **The brands are the primary enforcement.** Only `govern()` makes a `CallerRunnable`, and
  nothing else can be handed to the run. The specs below are the backstop for code that never
  holds a brand.
- **The specs that pin the rule:**
  - `governance/sql_generation_sites.spec.ts` uses the type checker to find every read of a
    Malloy SQL member: `QueryMaterializer`'s `run`, `getPreparedResult`, `getSQL` and the rest,
    `PreparedQuery.preparedResult`, `PreparedResult.sql`, `PersistSource.getSQL`,
    `Runtime.getBuildTargets`, `BuildTarget.sql` and `buildSQL`, and `ModelMaterializer.search`
    and `searchValueMap`. It matches each by its declaring symbol, so a `Pick<>` or an alias is
    caught. It also catches a structural stand-in, a literal, constant or computed element
    access, a destructuring, and an `as any` cast of a SQL-bearing value. It fails on any of them
    outside the three modules above; there is no list of allowed sites. It also pins who may
    import `build_statement.ts`, `readMetadata` and `raw_table_facts.ts`.
  - Two ratchets in the same spec cover what hides a SQL member from those checks. Both are
    keyed by file and enclosing symbol, so a new site, or one more in a symbol, fails:
    - every type assertion (`as T`, `<T>x`, `as never`) whose value holds a SQL member, or whose
      value is opaque (`unknown`, `any`, `never`) and whose target type holds one;
    - every SQL-bearing value passed to a parameter typed `unknown`, `any`, `object` or `{}`, or a
      function's bare type parameter (`Reflect.get`, a generic indexed helper).

    The pinned sites are the compiled-IR readers' views. The hand-off ratchet exempts a call into
    a SQL module, which holds because none of their exports returns a parameter it took as
    `unknown`, `any` or a bare type parameter; the spec pins that too. Only a standard or
    library container's type parameter (`Map<K, V>`, `Promise<T>`) is treated as keeping a
    value typed.
  - Its check for "holds a SQL member" is one level deep: a value wrapped in an object or an
    array (`{ q }`, `[q]`) is not seen.
  - It also checks that `compile_facts.ts` never runs a query.
  - A probe module in the spec proves each form is caught, the ratchets' included.
  - `governance/governed_runnable_audit.spec.ts` uses the type checker, so it sees through
    aliases. It pins who mints and unwraps each brand, flags any cast to a brand, and pins the
    callers of `declaredBuild()`. It has a probe of its own.
- **What "an author's declaration" means is enforced by who may call `declaredBuild()`.** The
  audit spec pins its callers to `materialization/plan/`, `materialization/run/` and `extracts/`.
  No request path reaches those modules with a caller's text.
- **`governBuild()` fails closed.** A build has no caller and no givens. It refuses a query that
  carries any gate, reads any given, or whose gate walk cannot decide. The refusal is
  `extract-caller-dependent`, the finding the extract scan raises for the same query at load. It is
  never retried.
- **A built table holds every caller's rows.** Every read of it is a `CallerRunnable`, so it is
  governed. The plan's refusals keep any access decision out of a build: `tableKeepsGates`,
  `assertTierEligible` and `extract-caller-dependent`.

**The one exception: raw SQL routes.** `sqlQuery`, `sqlSource` and `sqlTemporaryTable`, environment-
and package-scoped, run the caller's SQL on a connection through `Connection.runSQL`.

- They compile no model, so there is no gate for policy to apply.
- They are out of this rule by construction.
- The gateway must restrict them ([security posture](security-posture.md), item 4).

**Specs that show a gate holds on every leg:**

| Leg | Spec |
|---|---|
| served copy | `tests/component/r4/g3_gates.component.spec.ts` |
| persisted view | `tests/component/r4/persisted_view.component.spec.ts` |
| persisted query | `tests/component/r4/persisted_query.component.spec.ts` |
| rollup | `tests/component/r4/gated_rollup.component.spec.ts` |
| live | `tests/component/authorize/row_level_enforcement.component.spec.ts`, `tests/component/authorize/gate_semantics.component.spec.ts` |
| extract read | `tests/integration/extracts/extracts_binding.integration.spec.ts` ("filters a copy's rows per caller by an #(access_filter) on its target's own source"; opt-in, needs Postgres) |
| extract over a stored source (build) | `tests/component/r4/build_route_governed.component.spec.ts` |

## Known divergences

Each was verified on main when this page was written (`be8cd4e43`) and audited again for 0.25.0.
Each is removed, kept with the mechanism as its stated reason, or open. Paths are under
`packages/server/src/service/`.

### Removed

- **Divergence 1. Plan: one plan for every kind** (removed in 0.25.0). The extract planner stays where it is,
  since it needs origin and destination I/O under a bound after the stored plan crosses the load
  worker, but callers read one plan: `PackageMaterialization.getBuildPlan()` returns stored entries
  and extracts together (`materialization/package_materialization.ts`, joined by
  `materialization/plan/extract_plan.ts`). Code that must not see extracts says so, with
  `getBuildPlan({ mechanism: "stored" })`; the run's freshness index, instruction checks and
  reclaim targets read it that way. The content addresses are unchanged: neither address function
  moved, and the materialization goldens read the one plan.
- **Divergence 7. Status: one verdict list** (removed in 0.25.0). Every planned table has a row in the live
  `serveVerdicts`, an extract's `serves` or `awaiting_build` and never `live`
  (`PackageMaterialization.serveVerdicts`). v0 keeps the `/status` entry's `extracts[]` as an
  extract's generation detail; v1 has `VersionStatus.serveVerdicts` alone, each extract's row
  carrying its `ExtractStatus`.
- **Divergence 3. Instruction: the generation is the instruction's and the entry's own** (removed in
  0.25.0, the generation only). `BuildInstruction.generation` and `ManifestEntry.generation` name
  it for every kind built in generations; v0 read `extract.generation` as a deprecated alias until
  0.28.0, and v1 never had one (`materialization/domain/extract_instructions.ts`;
  `namedGeneration` in `materialization/domain/extract_generation.ts`). The fixed table name and the destination stay the extract's, below.
- **Divergence 4. Run: one walk of the build graph** (removed in 0.25.0). A run walks its tables once
  (`materialization/run/run_walk.ts`), a builder per mechanism (the stored tables' in
  `materialization/run/instructed_build.ts`, the extracts' `extractBuilder`), so a table of any
  kind follows every table of the run it reads, a cancel stops the walk before its next table of
  any kind, and a pipeline built in place is one more builder, with no pass of its own. Auto mode's
  choice of an extract's generation (`materialization/run/extract_auto_orders.ts`) stays, a property
  of the generational builder.
- **Divergence 2. Plan: `neverLive` was set only on extracts** (removed in 0.25.0). It is now
  derived from the entry's resolved `freshness.fallback`, never its kind, by one call where the plan
  attaches freshness (`materialization/domain/never_live.ts` `neverLiveOf`, from
  `materialization/plan/build_plan.ts` `markNeverLive` and `materialization/plan/extract_plan.ts`):
  every planned entry or refused source declared `refuse` carries it, and an extract resolves to
  `refuse`, fixed ([freshness](freshness.md), Decision 6).
- **Divergence 5. Manifest: freshness was stamped on every entry but an extract's** (removed in
  0.25.0). Every kind is held to one rule, from its declaration alone
  (`materialization/run/freshness_stamp.ts`, `declaredFreshnessIndex` with the package's
  extracts, read by the bind through `domain/freshness.ts` `withDeclaredFreshness`): the declared
  window, the fallback (an extract's `refuse`, fixed) and the declared max. A manifest entry
  carries only `dataAsOf` (an extract keeps the one its build read at); a window, fallback or max
  a host still sends on one is ignored, an extract's included. The echo check
  (`readEchoedGeneration`) ignores the freshness fields.
- **Divergence 11. Serving verdict: a rollup answered live on any store failure, whatever its
  fallback** (removed in 0.25.0). The behaviour Decision 6 decided stays (a rollup falls to its base
  source, unless `refuse`), because a rollup only accelerates: its base answers the same question.
  It is now the freshness rule's, not a kind test: each binding's store-failure fallback is resolved
  with its freshness (`domain/freshness.ts` `storeFailureFallbackOf`: `refuse` refuses, a rollup
  falls to its base, `live` retries live), and `serve/leg.ts` reads only that. Under `refuse` a
  store failure, a stored-schema error (drift) included, is never retried on the warehouse, a rollup
  over a `refuse` base included ([materialization](materialization.md#freshness-a-window-and-a-fallback)).

### Kept, with the mechanism as the reason

- **Divergence 6. Binding: extract entries are bound into a map of their own**
  (`materialization/binding_lifecycle.ts`, `extractEntries`). The two mechanisms bind differently:
  a stored entry is admitted and its served copies recompile over the new snapshot, while a
  never-live generation needs no served copy, since its readers compile to a stable name and are
  pinned per query. The query pin is already one: a `Snapshot` holds both.
- **Divergence 8. Ownership and reclaim: generational tables follow their own retention.** Generations are
  write-once and may be the host's; an incremental generation shares its base's table; dropping a
  DuckLake table frees no files until its snapshots expire. So the reclaimer keeps them except when
  their version is archived or deleted, and expires their snapshots when it drops them. Only an
  auto run's generations take this path: one a host instructed is the host's to drop, archived
  version or not ([extracts](extracts.md#manifest-entries))
  (`materialization/domain/table_ledger.ts`, `materialization/run/reclaimer.ts`). Stored tables
  take this rule when they move onto generations. An ingest's table holds data that cannot be rebuilt, so no reclaim
  drops it; only its snapshots no bound version reads expire ([ingest](ingest-design.md#5-stopping-cadence-serving-retention)).
- **Divergence 9. Index: `#(index)` has no plan entry, instruction or manifest entry**, because it is not a
  built table (see the principle). The plan lists indexes in `indexes[]`, and re-embedding after a
  run is a step the host follows
  ([re-embedding dimensional indexes](materialization.md#re-embedding-dimensional-indexes-after-a-run)).
- **Divergence 3 (the rest). Instruction: only an extract carries a fixed table name or a
  destination.** An extract's instruction names `<address>__g<n>`, where other kinds take the table
  name the host chooses (`materialization/domain/extract_instructions.ts`), and only an extract's
  instruction may carry a `destination`, a fact of the managed catalog its generations are written
  to: on a stored table it is retired, and refused (`materialization/run/run_instructions.ts`).

### Open

Number 10, an index over extracts listing no upstreams, was a bug, fixed by #2462 before this
audit (`materialization/plan/index_upstreams.ts` counts the package's extracts).

Checked and not a divergence: the standalone scheduler fires whole-package runs with no
kind-specific logic (`materialization/run/materialization_scheduler.ts:469-484`).

## Open decisions

**Decision 1 (decided for 0.25.0): which divergences above are removed, and which are kept with a
reason.** As sorted above: 1, 2, 3 (the generation), 4, 5, 7 and 11 removed; 6, 8, 9 and the rest of 3 kept,
each with its mechanism as the reason.

**Decision 2 (decided): where external pipelines enter these contracts.** Accepted as the ingest
design's authors proposed ([ingest §10](ingest-design.md#10-open-questions-for-the-maintainers-review)).

- **A pipeline run is one more plan entry of its own package's run.** An ingest, or a run of the
  [dbt child](dbt.md), is built by the same run walk as every other table, as one more builder, with
  no pass of its own ([dbt roadmap S6](dbt-roadmap.md#the-open-source-primitives)).
- **dlt and dbt share every shape.** A pipeline is one origin kind, with `runner: dlt | dbt`; its plan
  entry, instruction, run, manifest entry, status and serve verdict are the shapes every built table
  uses, with the runner's own fields under the runner's key
  ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)).
- **dbt's plan entry is per `#(pipeline) dbt=` injection point,** and its run status and manifest
  entries come from `run_results.json`, per node ([dbt §4](dbt.md#4-plan-run-and-manifest)).
- **An ingest's generation is a snapshot of one stable table per stream,** committed through the load
  primitive ([ingest §3](ingest-design.md#3-the-streams-table)).

None of it is built: `#(pipeline)` is reserved and read by nothing yet.

**Decided: stored tables over dbt outputs.** A `#(materialize)` table, a rollup or a persisted query
may read a dbt output ([dbt §7](dbt.md#7-stored-tables-over-dbt-outputs)).

- **In place,** it is an ordinary stored table over a table input, rebuilt on "new data arrived".
- **In the dbt child's opt-in generations mode,** it is built in the same run as the generation it
  reads, and bound with it in one manifest.
- **A stored table over an extract's reader stays refused**
  ([extracts](extracts.md#stored-tables-over-an-extract)).
- **A dbt output past its bound does not refuse the stored table over it.** A plain source over the
  dbt output is refused past the output's bound, since a pipeline output is never live
  ([freshness](freshness.md#5-open-decisions), Decision 13). A stored table over it is not refused
  for that reason: it follows its own `freshness.fallback` (Decision 6). Under `live` it answers
  live, by its own query over the dbt relation; under `refuse` it is refused.

**Decision 3 (decided for 0.25.0): the serve verdict in v1.** v1 status carries one verdict per
planned table of every kind, extracts included, as `VersionStatus.serveVerdicts`, replacing the
draft's `extracts`. Each row carries its address, kind, mechanism, target, state, reason and
problem, the bound `physicalTableName`, and for a generational table its `generation` and
`manifestGeneration`; an extract's row also carries its `ExtractStatus`. v0 keeps both lists.
