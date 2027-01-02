# domain

## Purpose

The vocabulary materialization's layers share. It holds the types a table is
described by on its way from plan to run to serve, and the rules that are
total functions of them. Every type that crosses the package-load worker is
plain data.

What it does not do:

- No I/O of its own. A few functions run reader ports or tasks the caller
  passes in (`bounded_pool.ts`, `extract_resolution.ts`,
  `extract_snapshots.ts`, `upstream_schemas.ts`, the reader port in
  `target_containers.ts`).
- No clock read (a ratchet in
  [`../layer_rules.spec.ts`](../layer_rules.spec.ts) checks it), no logging,
  no metrics, no settings. An instant is always an argument.
- No planning, building or serving. Those are the sibling layers
  [`../plan/`](../plan/), [`../run/`](../run/) and [`../serve/`](../serve/),
  composed by the facade in [`..`](../README.md).

The two mechanisms (stored tables and extracts), the tiers, and which
concepts they share or vary on are defined in the parent
[`../README.md`](../README.md), the domain model of record. The user-facing
contracts are [`docs/materialization.md`](../../../../../../docs/materialization.md)
and [`docs/extracts.md`](../../../../../../docs/extracts.md).

## Interface

**Public files:** every file (an open library).

Every file here is public: outside `service/materialization/`, code may
import only `materialization/index.ts` and `materialization/domain/` (lint
rule R10 in [`eslint.config.mjs`](../../../../eslint.config.mjs); the
materialization module is not listed in `module_public.mjs` because it
declares its surface in its own rules). There is no index file; callers
import the file they need.

Who imports it, by directory (production code):

- inside materialization: `run/` most, then `plan/`, `serve/`, the facade
  files in `materialization/`, `text/`, `reads/`, `run/sql/`,
  `serve/collation/`;
- outside: `service/extracts/`, `service/query/`, `service/package/` and
  `service/package/load/`, `service/model/`, `service/core/` and
  `service/core/annotations/`, `service/entities/`, `service/connections/`,
  `service/inputs/`, `service/environment/`, `service/admin/`,
  `service/versions/`, `service/model/ir/`, `service/connections/types/`,
  `controller/`, `storage/`, `retrieval/index/`, and the root
  `materialization_metrics.ts` and `transient_database_errors.ts`.

The most widely read entry points:

- [`vocabulary.ts`](./vocabulary.ts): `TABLE_KINDS`, `TIERS`, `LEGS` and
  their types. Every other kind, tier or leg union is one of these or a part
  of one.
- [`types.ts`](./types.ts): the build protocol's wire shapes, including
  `ManifestEntry`, `RefusedSource` and `KeptTable`.
- [`binding.ts`](./binding.ts): `Binding`, `Snapshot`, `pin`,
  `PinnedStore`.
- [`package_plan.ts`](./package_plan.ts): `PackagePlan`, `TablePlanData`.
- [`dialect.ts`](./dialect.ts): `DialectName` and the `CAPABILITIES` table.
- [`freshness.ts`](./freshness.ts): whether a table is fresh enough to read
  at an instant.
- [`admission.ts`](./admission.ts): `admitRead` over `ReadFacts`, called only
  by `serve/read_admission.ts`.

## Domain model

The records this directory owns, in the order a table meets them:

- **Plan.** `PlanInput` (what a package exposes to be planned) becomes a
  `CompiledBuildPlan` (each connection's build order as `SourceBuild`s,
  walked by `sourcesInBuildOrder`) and a `PackagePlan` (every planned table
  as `TablePlanData`, plus eligibility and the refusals counted; the one plan
  shape that crosses the load worker). Per table, `TablePlan` in
  `table_plans.ts` carries the kind fixed at plan time; `MaterializePlan` and
  `RollupPlan` hold the per-kind detail. Findings the plan cannot carry are
  `PlanDiagnostic`s; sources that failed to plan are omissions.
- **Extracts.** `PlannedExtract` (`extract_generation.ts`) is an extract's
  builds as data. An extract's generations are DuckLake snapshots
  (`extract_snapshots.ts`).
- **Build.** Every build commits a generation: an integer of 1 or more,
  monotonic per the address its table was built at (`generation.ts`, one
  rule for both mechanisms). A built table is described by a `ManifestEntry`
  (`types.ts`) with its `ColumnContract` (`column_contract.ts`). A build
  pins its upstreams once (`pinBuild`, `resolveUpstream` in
  `build_resolution.ts`): each is bound, or refused with a code.
- **Serving.** A `Binding` is one table as serving reads it, its kind and
  tier carried from the plan. A `Snapshot` is the binding store: one handle
  per table (`HandleEntry`), stored tables under `stored:<address>`, extracts
  under their address. A query pins it once (`pin`); the pin resolves each
  handle once (`PinnedStore`) as bound fresh, bound stale, live or refused.
  Freshness is read there and nowhere else. Serving and a build use one
  resolver, `resolve` in `resolver.ts`, under different policies
  (`SERVING_POLICY`, `BUILD_POLICY`). The extract half is `resolveExtracts`
  in `extract_resolution.ts`, with `ServedGenerations` remembering the last
  generation served.
- **Read admission.** `admitRead` (`admission.ts`) decides whether an answer
  read from stored tables is used or declined, over the gate policy
  (`gate_policy.ts`), exactness, zone, collation, row scope and a
  composite's row filter. A serving leg's decline is a row of
  `leg_decline.ts` (`LegDecline`, with a public `SkipReason`); a stored
  source not served is a row of `source_decline.ts`.
- **Run history and reclaim.** `serving_line.ts` decides which of a
  package's runs a reader serves from (`ServingReader`) and folds a run
  history (`newestServingEntries`, `newestIncrementalEntries`, over
  `RunRecord`). `table_ledger.ts` decides whether a run's table may be
  renamed or dropped (`renameVerdict`, `dropVerdict`), keeping on doubt.
  `physical_table.ts` decides which physical table a name names
  (`TableRecord`).

## Architecture

### Import rules

R5 in [`eslint.config.mjs`](../../../../eslint.config.mjs): a file here
imports only this directory, `api.ts`, `service/core/source_identity.ts`
(the one sourceID reader) and `service/address/digest.ts` (the hash
primitives). Malloy's packages are imported as types only. Type imports are
held to the same rule.

[`../layer_rules.spec.ts`](../layer_rules.spec.ts) adds ratchets that name
files here:

- domain reads no clock;
- kinds, tiers and legs are spelled out only in `vocabulary.ts`;
- a table name is compared only by `physical_table.ts` (and `table_name.ts`);
- the gate-policy predicates (`tableKeepsGates`, `legMayPassGate`,
  `answerKeepsGates`, `gateColumnsExact`) are read by `admission.ts`, and `tableKeepsGates` also by
  `plan/materialization_eligibility.ts` and `plan/rollup_plan.ts` (both
  allowlisted, `RATCHET_ADMISSION_IMPORTS` in
  `packages/server/materialization_allowlists.mjs`); and `admitRead` only by `serve/read_admission.ts`.

### Modules

Each row lists what the file decides and the directories whose production
code imports it (`mz` is `service/materialization`; the facade files directly
in `mz/` are left out of the column).

#### Words, dialects and column types

| Module                 | Responsibility                                                                                                                                                                | Imported by                                                                             |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `vocabulary.ts`        | The one list of each word: table kinds, tiers (`database`, `extract`), legs                                                                                                   | `mz/plan`, `mz/serve`, `query`, the metrics                                             |
| `dialect.ts`           | One closed `DialectName` and a total table of capability flags (incremental DML, `MERGE`, the swap, nested columns, case folding, name budget); an unknown dialect has none   | most layers, `extracts`, `query`, `core`, `connections`, `admin`                        |
| `sql_literal.ts`       | SQL string literals; each dialect's escape rule held as data                                                                                                                  | `mz/run`, `mz/run/sql`, `mz/serve/collation`, `core`                                    |
| `duckdb_sql.ts`        | DuckDB quoting and the DuckLake commit-message statement                                                                                                                      | `mz/run`, `extracts`, `admin`                                                           |
| `native_type.ts`       | The canonical spelling of native type text, and a DuckDB `DECIMAL(p,s)`'s digits                                                                                              | `mz/run`, `extracts`                                                                    |
| `native_synonyms.ts`   | Native type synonyms per dialect, so a contract captured by another release still compares                                                                                    | `inputs`                                                                                |
| `duckdb_type.ts`       | A DuckDB type as `DESCRIBE` spells it, parsed                                                                                                                                 | `mz/run`, `extracts`                                                                    |
| `ducklake_type.ts`     | The type a DuckLake column is stored as where DuckDB 2.0 names one that DuckDB 1.x did not have                                                                               | `mz/ducklake_column_types.ts`, `extracts`, `admin`                                      |
| `databricks_type.ts`   | A Databricks type as `DESCRIBE QUERY` writes it, parsed                                                                                                                       | `mz/run`, `extracts`                                                                    |
| `trino_type.ts`        | A Trino type as `DESCRIBE OUTPUT` writes it, parsed                                                                                                                           | `mz/run`, `extracts`                                                                    |
| `lossless_widening.ts` | The one widening rule: whether a column may change type with no value changed, and which delta number columns a stored table cannot hold                                      | `mz/run`, `inputs`, `admin`                                                             |
| `collation.ts`         | How a string column compares: the three-way judgement and the Postgres, DuckDB and BigQuery readings                                                                          | `mz/run`, `mz/serve`, `extracts`, `model`, `package`, `mz/run/sql`                      |
| `access_reads.ts`      | `AccessReads`: what a version's file says of what a source's access rules compare                                                                                             | `mz/plan`, `mz/access_warnings.ts`, `service/compile/saves`                             |
| `real_tables.ts`       | Which columns are stored columns of a real table, now and at each build, and whether what a rule compares is (`areReal`)                                                      | `mz/run`, `mz/serve`, `mz/access_warnings.ts`, `service/connections`                    |
| `string_reads.ts`      | `StringReads`: what a version's file says of how to learn how a source compares strings                                                                                       | `mz/plan`, `mz/serve`, `compile/saves`                                                  |
| `column_diff.ts`       | The one column walk: each captured column matched by name (exactly or by a case-fold rule) to one observed now                                                                | `mz/run`, `inputs`, `controller`                                                        |
| `column_contract.ts`   | A built table's column contract (`ManifestEntry.contract`): shape, tolerant reader, digest, each column's `compare` and `gateExact`, and key-check naming (`contractKeyName`) | `mz/plan`, `mz/run`, `mz/serve`, `inputs`, `package`, root `materialization_metrics.ts` |
| `upstream_schemas.ts`  | The native column types of a build's upstream tables and what the content address folds from them, and each stored column's origin                                            | `mz/plan`, `mz/run`, `package`, `package/load`                                          |
| `key_check.ts`         | What a key check proves and what its failure does, by kind; the three-state key verdict                                                                                       | `mz/plan`, `mz/run`, `mz/serve`, `mz/text`                                              |
| `key_match.ts`         | The NULL-safe key predicate an incremental merge and the admin table load match rows by: `=` on every key, a key NULL on both sides a match                                   | `mz/run`, `admin`                                                                       |
| `key_type_probe.ts`    | DuckDB `HUGEINT` against `UHUGEINT` keys, which Malloy records alike: the 128-bit test and the probe's column names                                                           | `mz/plan`, `mz/run`, `mz/serve`, `mz/text`                                              |

#### The plan

| Module                        | Responsibility                                                                                                                                        | Imported by                                                    |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| `plan_input.ts`               | What a package exposes for its build plan to be compiled                                                                                              | `mz/plan`, `package`, `package/load`                           |
| `package_plan.ts`             | `PackagePlan`: every planned table as `TablePlanData`, the wire projection, eligibility, the load gate's inputs and the counted refusals              | `mz/plan`, `mz/run`, `package`, `package/load`                 |
| `saved_bases.ts`              | `SavedBases`: what each source is written over, by the plan in force, and which sources there are                                                     | `mz/plan`, `mz/text`                                           |
| `compiled_build_plan.ts`      | `CompiledBuildPlan`: each connection's build order, each source's planned table and live source, and the build-order walk                             | `mz/plan`, `mz/run`                                            |
| `table_plans.ts`              | `TablePlan` per stored table, and the plans of a `#(materialize)` source, a persisted view, a persisted query and a rollup; a table's classified gate | `mz/plan`, `mz/run`, `mz/serve`, `mz/text`, `package`, `query` |
| `read_time_terms.ts`          | A source's read-time `where:` terms as data, rolling windows, and the instant below which a refresh may delete a window's rows                        | `mz/plan`, `mz/run`, `mz/serve`, `mz/text`, `core`             |
| `incremental.ts`              | An incremental declaration as data: `refresh=`, `watermark=`, `merge_key=`, the strategy they imply, what is malformed, a pair table's delta layout   | `mz/plan`, `mz/run`, `package`, `core/annotations`             |
| `rollup_grain.ts`             | A rollup's grain entries and the columns that store them (`account.region` as `account__region`)                                                      | `mz/plan`, `mz/serve`, `mz/text`                               |
| `rollup_measures.ts`          | A rollup's measure expressions and the synthesized `RollupPlan` with each measure's merge                                                             | `mz/plan`, `mz/run`, `mz/serve`, `mz/text`                     |
| `query_metadata_group.ts`     | `readQueryMetadataGroup`: the strict `query_metadata` reader `#(materialize)` and `#(extract)` share                                                  | `mz/plan`, `extracts`, `core`, `model`                         |
| `query_shaped.ts`             | Whether a compiled source is query-shaped (a query or a `.sql()` source)                                                                              | `mz/plan`, `model/ir`                                          |
| `identity_build.ts`           | Whether a `#@ persist` source's build is the source itself                                                                                            | `mz/plan`, `mz/serve`                                          |
| `index_upstreams.ts`          | The shapes of the plan's `indexes`: each fingerprinted `#(index)` dimension and its reach, or why it is unknown                                       | `mz/plan`, `entities`, `package`                               |
| `freshness_facts.ts`          | What the planner records for the freshness checks: declarations, follows, chain links, extensions                                                     | `mz/plan`, `core/annotations`, `package/load`                  |
| `target_containers.ts`        | The container a `name=` places a table in, its reading, the reader port, and the `container_not_found` refusal's words                                | `mz/plan`, `mz/run`, `package`, `package/load`                 |
| `omitted_sources.ts`          | The sources and files a plan left out because planning them failed                                                                                    | `mz/plan`, `mz/text`, `environment`                            |
| `plan_diagnostic.ts`          | `PlanDiagnostic` and the closed list of its codes (the `code` label of `publisher_materialization_plan_findings_total`)                               | `mz/plan`, `mz/run`, `package/load`                            |
| `unreturned_plan_findings.ts` | Where a worker's plan findings go when the plan never comes back                                                                                      | `package/load`                                                 |
| `one_plan.ts`                 | `plansAnyTable`: whether the one build plan (stored and extracts) plans any table                                                                     | `mz/run`                                                       |
| `never_live.ts`               | The plan's `neverLive` marker on an extract's entry, and the extract fallback (`refuse`)                                                              | `mz/plan`, `mz/run`, `mz/serve`                                |
| `read_cost.ts`                | The order legs try stored tables in: cheapest read first                                                                                              | `mz/plan`                                                      |
| `source_connection_type.ts`   | Which connection types the passthrough reads a source from, and the refusal of author SQL on a managed catalog                                        | `mz/plan`, `mz/run`, `connections/types`                       |
| `same_catalog_build.ts`       | Whether a source and destination are the same DuckLake catalog, and so whether a build may run read-write on it                                       | `mz/plan`, `mz/run`, `extracts`, `connections/types`           |

#### Builds, generations and table names

| Module                      | Responsibility                                                                                                                                                                                    | Imported by                                                  |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| `types.ts`                  | The build protocol's types: wire shapes, the build manifest, the freshness-aware `ManifestEntry`, `RefusedSource`, `KeptTable`                                                                    | every layer and most of the server outside it                |
| `generation.ts`             | One generation rule for both mechanisms: its address scope, the next one a standalone run mints, the instruction check                                                                            | `mz/run`, `extracts`, `controller`                           |
| `extract_generation.ts`     | `PlannedExtract`; a generation's table name, a standalone run's generation and mode, a chained extract's `dataAsOf`, the manifest entry a built generation reports                                | `mz/plan`, `mz/run`, `extracts`, `package`, `model`          |
| `extract_instructions.ts`   | A host's extract instructions held to the contract                                                                                                                                                | `mz/run`                                                     |
| `extract_snapshots.ts`      | An extract's generations as DuckLake snapshots: commit tag, per-address head table, expiry by version list                                                                                        | `mz/run`, `extracts`                                         |
| `fence.ts`                  | The host's fence: a run's epoch (`buildInstructions.fence`), its ambient store, the fence table's and in-place write's statements, and the newest epoch among an extract address's tagged commits | `controller`, `mz/run`, `storage`                            |
| `watermark.ts`              | The watermark and `lookback=` rule for both mechanisms, and the delta that keeps NULL watermarks                                                                                                  | `mz/plan`, `mz/run`, `extracts`                              |
| `build_resolution.ts`       | A build's pin: its upstream entries resolved once under the build policy (`pinBuild`, `resolveUpstream`), bound or refused with a code                                                            | `mz/run`                                                     |
| `run_not_planned.ts`        | `RunNotPlannedError`, of a run that nothing says what to build for, and whether it can succeed later                                                                                              | `mz/run`, `start`                                            |
| `build_cancelled.ts`        | `BuildCancelledError`, thrown at a checkpoint once a run is cancelled                                                                                                                             | `mz/plan`, `mz/run`                                          |
| `build_file.ts`             | `BuildFile`, what a model file says as written, and `FileLeftOut`, one that a run goes without                                                                                                    | `mz/plan`, `mz/run`                                          |
| `bounded_pool.ts`           | `runBounded`: run tasks at most N at once, results in order                                                                                                                                       | `mz/run`, `mz/serve`, `extracts`                             |
| `table_name.ts`             | The readable name Publisher gives a table, `<pkg>__<file>__<source>[__v<ver>]__p<8 hex>`, its budget and truncation                                                                               | `mz/plan`, `mz/run`, `extracts`, `model`, `core/annotations` |
| `storage_table_path.ts`     | A storage destination's schema and an extract table's path in it                                                                                                                                  | `mz/plan`, `mz/run`, `extracts`, `connections`               |
| `destination_table_path.ts` | Where a managed DuckLake `.table()` path lives on a destination over the same catalog                                                                                                             | `extracts`, `package/load`                                   |
| `physical_table.ts`         | Which physical table a name names: `TableRecord`, its exact and leaf keys, and the may-be-same comparison                                                                                         | `mz/run`                                                     |
| `serving_line.ts`           | Which runs a reader serves from (`ServingReader`), the run metadata keys, and the folds over a run history                                                                                        | `mz/run`, `environment`                                      |
| `table_ledger.ts`           | Who may rename or drop a table a run built (`renameVerdict`, `dropVerdict`), keeping on doubt                                                                                                     | `mz/run`                                                     |
| `source_aliases.ts`         | Which names share one stored table, and which plan sources a manifest entry stands for                                                                                                            | `mz/run`                                                     |

#### Serving

| Module                    | Responsibility                                                                                                                                                    | Imported by                                                                     |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| `freshness.ts`            | Whether a stored table is fresh enough to read at an instant, and what a stale one does (`fallback`)                                                              | `mz/plan`, `mz/run`, `mz/serve`, `extracts`, `query`, `core`, `retrieval/index` |
| `binding.ts`              | `Binding`, `Snapshot` (the binding store) and `pin`: one query's fixed view of every table, the one place freshness is read                                       | `mz/run`, `mz/serve`, `extracts`, `query`, `package`, `model`                   |
| `resolver.ts`             | `resolve(handle, facts, overlay, policy)` and the two policies, `SERVING_POLICY` and `BUILD_POLICY`                                                               | `binding.ts`, `build_resolution.ts` (this directory only)                       |
| `extract_resolution.ts`   | The store's extract half: which generation each extract reads at the pin (`resolveExtracts`, `generationOf`), with the last-served fallback (`ServedGenerations`) | `extracts`, `package`                                                           |
| `gate_policy.ts`          | Whether a table keeps its source's gates when read, by kind and tier, with a row for extracts; fails closed                                                       | `admission.ts`, `mz/plan`, `mz/reads`, `mz/serve`, `extracts`                   |
| `gate_refusal.ts`         | The one name a gate refusal takes on every mechanism (`access_filter`, `authorize`, the extract code)                                                             | `mz/plan`, `mz/run`, `extracts`, `query`                                        |
| `number_given_literal.ts` | Whether a number given is written as an exact literal or a double, and which stored types hold an exact number                                                    | `mz/reads`                                                                      |
| `admission.ts`            | Read admission as one pure decision (`admitRead` over `ReadFacts`): used or declined, and why                                                                     | `mz/serve` (`read_admission.ts`)                                                |
| `leg_decline.ts`          | Why a stored table does not answer: each leg's check, and each serve verdict, to its `SkipReason`                                                                 | `mz/serve`, `query`                                                             |
| `source_decline.ts`       | One table of reasons a stored source is not served (the `reason` label of the served-copy bind and outcome metrics)                                               | `mz/serve`, `package`, the metrics                                              |

### Where things are added

A concept two layers share lands here, or it is not shared: a new arm of a
union, a row of a table. A new leg decline is a row in `leg_decline.ts`; its
public reason is an existing `SkipReason`. A new serve verdict is a row of the
map beside it. A new kind, or a gate a leg can keep, is a row in
`gate_policy.ts`. A new fact a stored read is judged by is a field of `ReadFacts` and a rule in `admitRead`, with its rows in
[`../admission_characterization.spec.ts`](../admission_characterization.spec.ts).
A rule that holds for one mechanism only is a row of the parent README's
per-mechanism table or a field that says which mechanism it is for, never a
second copy of the rule.

## Where to start reading

1. [`vocabulary.ts`](./vocabulary.ts): the words every other file uses.
2. [`package_plan.ts`](./package_plan.ts) and
   [`table_plans.ts`](./table_plans.ts): what the planner hands the run.
3. [`binding.ts`](./binding.ts), then [`resolver.ts`](./resolver.ts): the
   binding store and the pin.
4. [`admission.ts`](./admission.ts): how a stored read is admitted, over
   [`gate_policy.ts`](./gate_policy.ts).
