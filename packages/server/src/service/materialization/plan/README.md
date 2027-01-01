# plan

## Purpose

Turns a compiled package's materialization declarations into the tables a run
should build, and a refusal or an omission for each declaration it does not
plan. The declarations are `#(materialize)` on a source, a view or a named
query, and `#(rollup)`. It also plans a package's extracts into the same build
plan, and runs the publish- and load-time checks on those declarations
(invalid annotations, freshness rules, incremental keys).

It compiles and never runs. On the package-load worker the connection refuses
SQL (`runSQL` throws in `service/package/load/package_load_worker.ts`). It does
not:

- build tables. That is [`../run/`](../run/).
- bind built tables or answer queries from them. That is [`../serve/`](../serve/).
- hold the adopted plan across loads. That is the facade,
  [`../plan_lifecycle.ts`](../plan_lifecycle.ts).
- define the shared types. Those live in [`../domain/`](../domain/README.md).

The contract for authors is
[`docs/materialization.md`](../../../../../../docs/materialization.md),
[`docs/preaggregation.md`](../../../../../../docs/preaggregation.md),
[`docs/freshness.md`](../../../../../../docs/freshness.md) and
[`docs/extracts.md`](../../../../../../docs/extracts.md). The two mechanisms
(stored and extract) and the concepts they share are described in
[`../README.md`](../README.md).

A positive `#@ persist` written by an author is retired. It fails the load as
`persist-retired`, and the message carries the `#(materialize)` line to write
instead (`persist_plan.ts`, with `materializeNotes` in `declaration.ts`).
`#@ -persist` stays valid: it opts a source out of a stored table. The
generated build companions still declare their build sources with Malloy's
`#@ persist` directive. That is internal and not author syntax.

## Interface

**Public files:** none; outside code enters through the parent module's public
files.

`plan/` has no public files of its own. The rest of the server enters
materialization through [`../index.ts`](../index.ts) and `../domain/` (lint
rule R10 in `packages/server/eslint.config.mjs`). `index.ts` re-exports
`resolveIndexFreshness` (`freshness_checks.ts`), `withheldKeysOf`
(`addressing.ts`) and `withNameProblems` (`load_gate_text.ts`).

Inside materialization:

- The facade (`../plan_lifecycle.ts`) calls `withExtractPlan`
  (`extract_plan.ts`). It reads the load-gate text off the
  plan (`load_gate_text.ts`).
- `../package_materialization.ts` and `../package_warnings.ts` read
  `loadGateText`, `freshnessGateFindings`, `freshnessCheckFindings`,
  `gateJoinFreshnessWarnings` and `incrementalPolicyAdvisories`.
- A run enters `plan/` only through `../run/run_plan.ts`. It compiles the
  package and derives its `PackagePlan` as a load does. Only a run's plan
  compiles the key checks its builds run (`compileRunKeyChecks`).
  `planToBuild` makes the same plan with no compile, from the version's file and the
  build models of the load worker (`build_models.ts`). Each run and each
  simulated build of a held package is planned so. Only specs compile a plan here.

Imports from outside materialization that remain are each listed, with the
step that removes it, in `packages/server/materialization_allowlists.mjs`:

- `service/package/load/package_load_worker.ts`: `collectModelBuildPlan`,
  `finishPackagePlan` and `derivePackagePlan` (`build_plan.ts`), and the index
  reaches (`index_upstreams.ts`).
- `service/package/load/load_refusal.ts`: `load_gate_text.ts` and
  `persistNameProblems` (`persist_annotation_validation.ts`).
- `service/package/model.ts`: `build_plan.ts`, `persisted_view.ts`,
  `rollup_plan.ts`.
- `service/package/package.ts`: `incremental_policy.ts`,
  `materialization_config_validation.ts`, `persist_annotation_validation.ts`.

One import is allowed by rule: `service/extracts` imports `readRoute`,
`declares` and `storageOf` from `declaration.ts` directly, since importing it
through `index.ts` would create an import cycle.

## Domain model

The plan's output types are defined in `../domain/`. See
[`../domain/README.md`](../domain/README.md).

- **`TablePlan`** (`../domain/table_plans.ts`): one per planned table, in the
  plan's `tables`, keyed by `sourceID`. It carries the planned source, its
  build target, its declaring model, its classified gate, its base chain, and
  its kind. The planner that makes the table fixes the kind, and nothing
  downstream derives one. The build, its telemetry, eligibility and the wire
  projection read the kind off the table.

   | Kind          | Planned by                                                                                                                                          | Carries               |
   | ------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------- |
   | `materialize` | `materialize_plan.ts`, compiled by `materialize_compile.ts`                                                                                         | its `MaterializePlan` |
   | `pair`        | the same, for an inlined join_many                                                                                                                  | its `MaterializePlan` |
   | `rollup`      | `rollup_plan.ts`, compiled by `rollup_compile.ts`                                                                                                   | its rollup plan       |
   | `view`        | `persisted_view.ts`, compiled by `persisted_view_compile.ts`, for a view and a named query alike (`persisted_query.ts` reads a query's declaration) | nothing more          |

- **`PlanRefusal`** (`refusal.ts`): the one shape of a refusal, with
  `materialize`, `rollup`, `view` and `query` variants. A valid declaration the
  plan cannot build is refused alone. It becomes a package warning and a
  `refusedSources` entry on the wire. A malformed declaration is not a
  refusal: it fails the load through the load-gate text.
- **Omissions**: `omittedSources` and `omittedFiles`. A source is omitted when
  its leg threw (`leg_containment.ts`) or its file could not be planned.
- **`BuildPlan`** and **`PackagePlan`** (`../domain/package_plan.ts`):
  `deriveBuildPlan` projects the tables into the wire `BuildPlan`.
  `derivePackagePlan` produces the `PackagePlan`: every planned table as data,
  the wire plan, and what serving and the load gate read beside it. It is the
  one plan shape that crosses the load worker.
- **Plan diagnostics** (`plan_diagnostics.ts`): planners return findings
  instead of logging them. A derivation collects them
  (`collectPlanDiagnostics`) and hands them to its caller.

A plan has no lifecycle of its own here. Each derivation is a pure function of
the compiled package. The facade holds the adopted plan as one immutable
record (`PlanState`, in `../plan_lifecycle.ts`).

## Architecture

### The build path

1. Each model's declarations are read by `declaration.ts`. The planners plan
   and compile each generated companion: `#(materialize)`, persisted views and
   queries, and rollups. Each runs as a contained leg (`leg_containment.ts`),
   so a throw costs only that leg's sources in that file. One rule decides
   whether a source owns a table (`tableOwnerOf`). A source that only inherits
   a declaration has no table of its own.
2. Each planned table's gate is classified where the model compiled.
3. Per package, the plan adds rollup key checks, stored-table key checks,
   connection digests, and refusals of sources that would share a table
   (`eligibility_collect.ts`).
4. The worker and the main thread finish a package's parts through one tail,
   `finishPackagePlan`, and then `derivePackagePlan`. `extract_plan.ts` adds
   the extracts, each levelled after the extracts and stored tables it reads.

### Modules

One row per file, grouped by what it serves.

| File                                   | Group             | Responsibility                                                                                                                          |
| -------------------------------------- | ----------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `declaration.ts`                       | annotations       | The one reader of materialization's annotations; the placement rule (`placementOf`), `tableOwnerOf`, `materializeNotes`                 |
| `persist_plan.ts`                      | annotations       | A file's own `#@` lines: unparseable lines, an unattributable `#@ persist`, the `persist-retired` failure; `materializeOwnerAlongChain` |
| `persist_annotation_validation.ts`     | annotations       | `name=` values checked from the raw model text (quoted, a plain identifier path)                                                        |
| `materialization_config_validation.ts` | annotations       | Advisory checks of a package's materialization config                                                                                   |
| `refusal.ts`                           | annotations       | The refusal shape, each mechanism's codes, and a refusal read as a finding                                                              |
| `materialize_plan.ts`                  | `#(materialize)`  | Plans a source: stored columns, inlined joins and pair layout, key checks, extension parents                                            |
| `materialize_read_time.ts`             | `#(materialize)`  | A source's read-time terms and where each is written                                                                                    |
| `materialize_build_copy.ts`            | `#(materialize)`  | The build copy: terms taken out, access modifiers lifted, the parent re-rooted                                                          |
| `rolling_window.ts`                    | `#(materialize)`  | Rolling windows on a `#(materialize)` source                                                                                            |
| `build_file_generator.ts`              | `#(materialize)`  | The build companion's text: build sources, pair and key-check queries, level files                                                      |
| `materialize_compile.ts`               | `#(materialize)`  | Compiles the companion and judges each declaration                                                                                      |
| `persisted_view.ts`                    | views and queries | A persisted view's declaration, refusals and companion text                                                                             |
| `persisted_query.ts`                   | views and queries | A persisted named query's declarations                                                                                                  |
| `materialize_result.ts`                | views and queries | `#(materialize)` on a view or a named query                                                                                             |
| `persisted_view_compile.ts`            | views and queries | Compiles the companion and judges each view and query                                                                                   |
| `rollup_plan.ts`                       | `#(rollup)`       | Plans a rollup: grain, measures, key checks                                                                                             |
| `rollup_measure_grammar.ts`            | `#(rollup)`       | Which measures a rollup can store and merge                                                                                             |
| `rollup_base.ts`                       | `#(rollup)`       | What a rollup reads off its base: a fan-out join, its `name=` container                                                                 |
| `rollup_container.ts`                  | `#(rollup)`       | Which containers may be spliced into a rollup's table name                                                                              |
| `freshness_declaration.ts`             | `#(rollup)`       | A rollup's `freshness` group, read strictly                                                                                             |
| `rollup_compile.ts`                    | `#(rollup)`       | Compiles the rollup companion                                                                                                           |
| `downstream_upstreams.ts`              | downstreams       | The stored sources a view, query or rollup reaches                                                                                      |
| `stored_base_copy.ts`                  | downstreams       | A `#(materialize)` upstream re-rooted on its build source                                                                               |
| `over_stored_proof.ts`                 | downstreams       | Plan-time proof that a downstream compiled over a stored table builds its planned table                                                 |
| `build_plan.ts`                        | package plan      | Collects `TablePlan`s model by model, finishes the package, derives the wire and package plans                                          |
| `build_plan_compile.ts`                | package plan      | A run's plan from the version's file, and the plan compiled on the main thread, for a simulated build or an unfinished load             |
| `settled_refusals.ts`                  | package plan      | What each refusal record says a query gets under the declared fallback                                                                  |
| `stored_tables.ts`                     | package plan      | A version's plan over connections that are only a name and a dialect, for the version's own file                                        |
| `access_reads.ts`                      | package plan      | What the access rules of a source that reaches a stored table or an extract compare, for the version's own file                         |
| `string_reads.ts`                      | package plan      | What a database is asked about to learn how a source that reaches a stored table compares its strings, for the version's own file       |
| `refusing_declarations.ts`             | package plan      | The sources declared never to be answered live, for a version whose stored tables cannot be planned                                     |
| `plan_at_settings.ts`                  | package plan      | The plan of a version's stored tables under the connections of this moment, from its file and with no compile                           |
| `build_models.ts`                      | package plan      | What a run needs that the version's file lacks: the generated models, made on the load worker, and each table's source from them        |
| `run_key_checks.ts`                    | package plan      | The key checks that only a run's plan compiles                                                                                          |
| `container_warnings.ts`                | package plan      | Which schemas and datasets a version's tables need, and a warning for each that is not there                                            |
| `extract_plan.ts`                      | package plan      | Extracts in the plan, levelled after what they read                                                                                     |
| `plan_diagnostics.ts`                  | package plan      | Findings returned to the caller instead of logged                                                                                       |
| `leg_containment.ts`                   | package plan      | A leg's throw costs only its own sources in that file, reported as omitted                                                              |
| `addressing.ts`                        | addresses         | Build order, build targets, and the address a table is keyed by                                                                         |
| `text_addresses.ts`                    | addresses         | Records what each table's text address reads, and computes the address (`publisher-stored/1`)                                           |
| `table_build.ts`                       | addresses         | Which build of a compiled model holds a source's table, for the key that Malloy gives it                                                |
| `table_reads.ts`                       | addresses         | What a table's definition reads; narrows and adds plan edges                                                                            |
| `index_upstreams.ts`                   | addresses         | The planned tables each `#(index)` dimension may read                                                                                   |
| `eligibility_collect.ts`               | eligibility       | Which planned sources may build and serve; shared tables                                                                                |
| `materialization_eligibility.ts`       | eligibility       | What an eligible source carries into the build                                                                                          |
| `persist_source_fields.ts`             | eligibility       | Leaf readers of a planned source's annotation fields and columns                                                                        |
| `persist_dynamic_terms.ts`             | eligibility       | Where a source's givens sit, and whether it may be stored per caller                                                                    |
| `access_closure.ts`                    | eligibility       | The relations an access decision reads; a table stored as of its build may not feed one                                                 |
| `freshness_facts.ts`                   | freshness         | Facts recorded during planning for the freshness checks                                                                                 |
| `freshness_checks.ts`                  | freshness         | The freshness checks over a derived plan; an index's resolved freshness                                                                 |
| `plan_layers.ts`                       | freshness         | Layered freshness and query metadata a plan entry resolves                                                                              |
| `refused_freshness.ts`                 | freshness         | What a declaration refused before it was planned writes of its freshness                                                                |
| `source_bases.ts`                      | package plan      | What each source is written over, one step up, for the sources whose chain reaches a stored one                                         |
| `refuse_through_files.ts`              | freshness         | Warns of each source and query that a `refuse` declaration holds through a file which does not import it                                |
| `gate_join_freshness.ts`               | freshness         | Warns when a gate reads through a join a table bakes in, with no freshness bound                                                        |
| `incremental_declaration.ts`           | incremental       | The incremental keys of a declaration and the columns a delta writes                                                                    |
| `incremental_policy.ts`                | incremental       | The gate and advisory findings for an incremental declaration                                                                           |
| `load_gate_text.ts`                    | load gate         | The one text invalid annotations fail with, and the freshness gate findings, read off a `PackagePlan`                                   |

### Concurrency and persistence

`plan/` holds no locks. Its only module state is `WeakMap` memos keyed by
compiled objects (`addressing.ts`, `table_reads.ts`, `rollup_plan.ts`), the
unscoped diagnostics observer (`plan_diagnostics.ts`) and test seams. It reads
no storage and writes nothing. It runs on the package-load worker (compiling
only) and on the main thread (`build_plan_compile.ts`, against live
connections for schema reads). It returns data, and its callers log, count and
persist.

### Dependencies

- In (layer rules in `packages/server/eslint.config.mjs`): `../domain/`,
  `../text/`, `../reads/read_walk.ts`, `../stored_column_types.ts`, and server
  modules such as `service/model/ir`, `service/core`, `service/governance`
  (gate classification, givens) and `service/address`.
- Never: `../run/`, `../serve/` or `service/package/model.ts` (R7). `plan/`,
  `run/` and `serve/` never import one another (R8).
- `plan/` reads no setting (H6). Callers pass settings in. It emits no logs or
  metrics (H5).

### Adding a kind of table

A new kind of table needs four things: a `TableKind`
(`../domain/vocabulary.ts`), a declaration reader, a planner that sets the kind
on the tables it plans, and a gate-policy row (`../domain/gate_policy.ts`). Run
and bind do not branch on a kind beyond what the plan carries.

## Where to start reading

1. [`build_plan.ts`](./build_plan.ts): `collectModelBuildPlan`,
   `finishPackagePlan`, `derivePackagePlan` and `deriveBuildPlan`.
2. [`declaration.ts`](./declaration.ts): how a declaration is read and placed.
3. [`materialize_plan.ts`](./materialize_plan.ts), then
   [`materialize_compile.ts`](./materialize_compile.ts): the main planner.
4. [`load_gate_text.ts`](./load_gate_text.ts): what fails a load.
