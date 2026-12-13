# Materialization architecture: the shared runtime contracts

> **Status: proposed skeleton; nothing here ships.** This page names the runtime contracts every
> table Publisher builds goes through, and points at where each is defined today. It records one
> principle the maintainers hold, and lists where today's code departs from it as open findings. It
> invents no design: what is not cited is open.
>
> Here a **contract** is an API shape between Publisher and a host or a client (a plan entry, an
> instruction, a run, a manifest, a status, a serve verdict), not a table's input, output or column
> contract ([inputs §1](inputs.md#1-the-rule-and-its-terms)).

## The principle

Every built table uses the same plan entry, instruction, run, manifest, status, scheduler, and
ownership and reclaim. That holds for a `#(materialize)` source, view or named query, a `#(rollup)`,
an `#(extract)` generation, an `#(index)`, the v1 `#@ persist`, and the
[external pipelines](external-pipelines.md) once they land: ingest (dlt) and dbt run by Publisher
(both proposed), one origin kind with a `runner` of `dlt` or `dbt` (names pending: Kyle).
Anything kind-specific in one of those runtime contracts is a finding, to be removed or justified;
a pipeline's runner-specific fields sit under the runner's own key (for dbt, a manifest entry's
`dbt { relation, runId, manifestHash }`, [dbt §4](dbt.md#4-plan-run-and-manifest)).

A review of this page is invited from the author of the ingest (dlt) design, whose tables would be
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
- [build runner](build-runner.md): a Publisher started for one instructed build (proposed).

### Run

One build: its states, trigger, cancellation, and the slot it holds. Defined today by:

- v0 `Materialization` and `MaterializationStatus`, v1 `Run` and `RunStatus`;
- [build a materialization](materialization.md#build-a-materialization): states, the auto-load,
  cancellation, one active run per slot;
- [package versions](package-versions.md#materializations): per-version slots;
- [publisher-v1](publisher-v1.md#concurrency-and-leases): run leases (proposed).

### Manifest

What a run built, bound by the replicas that serve it. Defined today by:

- v0 `BuildManifest` and `ManifestEntry`, v1 `RunManifest` and `ManifestEntry`;
- [freshness](materialization.md#freshness-a-window-and-a-fallback): `freshnessWindowSeconds`,
  `freshnessFallback` and `dataAsOf`, and who stamps them;
- [extracts](extracts.md#manifest-entries): an extract's entry, `snapshot`, `upstreams`;
- [supplying the ledger yourself](materialization.md#supplying-the-ledger-yourself): `ledger`;
- [package versions](package-versions.md#bind-a-version-to-a-build-manifest): binding a manifest.

### Status

What one replica reports about what it serves. Defined today by:

- v0 `PackageStatus` (`serveVerdicts`, `extracts`), v1 `VersionStatus`;
- [the serve verdict](materialization.md#will-it-serve-the-serve-verdict) and
  [extracts per version](extracts.md#status-extracts-per-version);
- [inputs §7](inputs.md#7-the-read): the proposed `…/inputs` read, of which the `extracts[]` rows
  would be one filter.

### Serving verdict

Whether a query is answered from a built table, and why not. Defined today by:

- [the serve verdict](materialization.md#will-it-serve-the-serve-verdict) (`serves`,
  `awaiting_build`, `live`, and each reason), and
  [the path report](materialization.md#which-table-answered-a-query-the-path-report);
- [extracts](extracts.md#the-extract_-errors): the `EXTRACT_*` answers;
- [inputs §5](inputs.md#5-serving-and-refusal): the proposed rule that a source answers from its
  stored table within its bound, stale past its window, and, with no stored table satisfying its
  contract, live (a warehouse-backed source under `live`, with a healthy upstream) or refused (a
  warehouse-backed source under `refuse` or with a broken upstream, and an extract or ingest
  source);
- [freshness](freshness.md): the open freshness decisions.

The v1 spec carries no serve verdict today; where it lives in v1 is open.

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
three modules, one per kind (`packages/server/src/service/`):

| Kind | Made only by | Becomes SQL only in | What comes out |
|---|---|---|---|
| `CallerRunnable` | `QueryGovernor.govern()` | `query_execution.ts` | a caller's rows (`prepareAndRun`); that run's SQL (`preparedSQL`); `/compile`'s `sql` (`compiledSQL`) |
| `BuildRunnable` | `declaredBuild()` (an author's declaration) and `QueryGovernor.governBuild()` (an extract's query routed over stored tables) | `build_statement.ts` | the SQL a build runs to fill a table, and the checks it runs before writing |
| inspection (`CompileFacts`) | `compileFacts()` | `compile_facts.ts` | facts only, never SQL text: the result's shape, which tables the SQL reads, its digest, and the build IDs it looks up. Through `readMetadata`, a describe's column types or a column's collation (never a row value), and a package data file's row count |

- **Neither brand can generate SQL by itself.** Neither is assignable to a Malloy
  `QueryMaterializer`.
- **The specs that pin the rule:**
  - `governance/sql_generation_sites.spec.ts` finds every read of a Malloy SQL method (`run`,
    `getPreparedResult`, `getSQL` and the rest) with the type checker, and fails on any outside
    the three modules. There is no list of allowed sites.
  - `governance/governed_runnable_audit.spec.ts` pins who mints and unwraps each brand.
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
| live | `tests/component/authorize/row_level_enforcement.spec.ts`, `tests/component/authorize/gate_semantics.spec.ts` |
| extract read | `tests/integration/extracts/extracts_binding.integration.spec.ts` ("filters a copy's rows per caller by an #(access_filter) on its target's own source"; opt-in, needs Postgres) |
| extract over a stored source (build) | `tests/component/r4/build_route_governed.component.spec.ts` |

## Known divergences

Each is verified on main at the commit this page was written against (`be8cd4e43`), and each is an
open finding: to be removed, or kept with a stated reason. Paths are under
`packages/server/src/service/`.

1. **Plan: extracts are planned by a separate pipeline.** Every other kind is planned in
   `materialization/plan/build_plan.ts`; an extract's entries are joined onto that plan when it is
   served (`materialization/plan_lifecycle.ts:303-304`, `materialization/plan/extract_plan.ts:33`),
   and `build_plan.ts:2600-2601` says extracts are "bound at load, not yet planned".
2. **Plan: `neverLive` is set only on extracts** (`materialization/plan/extract_plan.ts:66,90`;
   false at `materialization/plan/build_plan.ts:2602` and
   `materialization/plan/eligibility_collect.ts:675`). It follows from an extract never being live;
   the open question is whether it should be a property of the freshness rule instead of the kind
   ([freshness](freshness.md), Decision 6).
3. **Instruction: only an extract carries a generation, a fixed table name, or a destination.**
   An extract's instruction requires `extract.generation` and the name `<address>__g<n>`; other
   kinds take the table name the host chooses
   (`materialization/domain/extract_instructions.ts:147-150,179-181,193-197`). Only an extract's
   instruction may carry a `destination`: on a stored table it is retired, and refused
   (`materialization/run/run_instructions.ts:1409-1419`).
4. **Run: extracts build in a pass of their own** after the stored tables
   (`materialization/run/materialization_service.ts:1468,2084,2100`), and in auto mode only an
   extract chooses its generation (`materialization/run/extract_auto_orders.ts:4-8`).
5. **Manifest: freshness is stamped on every entry but an extract's**
   (`materialization/run/freshness_stamp.ts:192-198`), so an extract's entry has `dataAsOf` and no
   window, fallback or max ([extracts](extracts.md#manifest-entries)).
6. **Binding: extract entries are bound into a map of their own**
   (`materialization/binding_lifecycle.ts:1225-1226`).
7. **Status: extracts report in `extracts[]`, not in `serveVerdicts`**
   (`environment.ts:7404`, `package.ts:2526`).
8. **Ownership and reclaim: extract generations follow their own retention.** The reclaimer keeps
   them except when their version is archived or deleted, and expires their snapshots when it drops
   them (`materialization/domain/table_ledger.ts:138-145`, `materialization/run/reclaimer.ts:357`).
9. **Index: `#(index)` has no plan entry, instruction or manifest entry.** The plan lists indexes
   in `indexes[]`, and re-embedding after a run is a step the host follows
   ([re-embedding dimensional indexes](materialization.md#re-embedding-dimensional-indexes-after-a-run)).
10. **Index over extracts, possibly a bug.** `planStoresNothing`
    (`materialization/plan/index_upstreams.ts:105-123`) counts the persist plan, build connections
    and rollup bases, and not extracts; its own comment (`:100-103`) says an index reading an extract
    would then list no upstreams and never be re-embedded. Not yet confirmed by a test.
11. **Serving verdict: a rollup answers live on any store failure, whatever its fallback.** A
    stored table answers live on a run-time read failure only under `freshness.fallback="live"`,
    and returns the error otherwise; a rollup always degrades to its base, "since a rollup only
    accelerates" (`materialization/serve/leg.ts:259-266`;
    [materialization](materialization.md#freshness-a-window-and-a-fallback)).

Checked and not a divergence: the standalone scheduler fires whole-package runs with no
kind-specific logic (`materialization/run/materialization_scheduler.ts:469-484`).

## Open decisions

**Decision 1 (open, for the maintainers): which divergences above are removed, and which are kept
with a reason.**

**Decision 2 (open, for the maintainers): where external pipelines enter these contracts.** Whether
a pipeline run, an ingest or a dbt run of the [dbt child](dbt.md), is a plan entry of its own
package's run, as [dbt roadmap S6](dbt-roadmap.md#the-open-source-primitives) describes, with its
instruction, manifest entry and status in the same shapes as the others. For dbt the plan entry is
per `#(pipeline) dbt=` injection point, and its run status and manifest entries come from `run_results.json`
per node ([dbt §4](dbt.md#4-plan-run-and-manifest), relayed, to confirm with Kyle); what stays open is
whether both runners share every shape, as [external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)
proposes.

**Relayed, to confirm with Kyle: stored tables over dbt outputs.** A `#(materialize)` table, a
rollup or a persisted query may read a dbt output. In place, it is an ordinary stored table over a
table input, rebuilt on "new data arrived". In the dbt child's opt-in generations mode, it is built
in the same run as the generation it reads and bound with it in one manifest. A stored table over
an extract's reader stays refused ([extracts](extracts.md#stored-tables-over-an-extract))
([dbt §7](dbt.md#7-stored-tables-over-dbt-outputs)).

**Decision 3 (open, for the maintainers): the serve verdict in v1.** Whether v1 status carries one
verdict per built table of every kind, extracts included.
