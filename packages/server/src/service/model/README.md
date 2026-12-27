# model

## Purpose

The model layer: compiling one Malloy model file, reading what it serves, and
the load-time checks that refuse or warn about it. Its subdirectory
[`ir/`](./ir/README.md) is the one reader of Malloy's compiled IR.

It holds the pieces that both load paths share, so the two cannot drift: the
package-load worker (`service/package/load/package_load_worker.ts`) and the
main-thread `Model` (`service/package/model.ts`). It does not hold the `Model`
or `Package` classes (`service/package/`), run a query (`service/query/`),
answer the `/compile` route (`service/compile/`), or decide what is
materialized (`service/materialization/`).

## Interface

**Public files:** every file (an open library).

`service/model` is an open library in
[`module_public.mjs`](../../../module_public.mjs).

Compiling a file:

- [`model_runtime.ts`](./model_runtime.ts): `createModelRuntime` and
  `createModelMaterializer` build a Malloy `Runtime` for one file of a package
  (connections, build manifest, text overlay); `makeHydrationRuntime` rebuilds
  a materializer from an already compiled `ModelDef`. Used by
  `package/model.ts`, `package/load/served_copy_compile.ts`,
  `governance/query_governor.ts` and `materialization/serve/`.
- [`model_notebook_cell.ts`](./model_notebook_cell.ts): compiles a legacy
  `.malloynb`'s cells.
- [`data_styles.ts`](./data_styles.ts): the data styles a `--! styles` line
  names.
- [`experimental_dialects.ts`](./experimental_dialects.ts):
  `acceptBundledExperimentalDialects`, called by `boot/main_server.ts` and by
  each load worker, since the dialect registry is per thread.
- [`translator_error.ts`](./translator_error.ts) and
  [`unresolved_table_problem.ts`](./unresolved_table_problem.ts): turn two
  unhelpful Malloy failures into compile problems an author can act on.

Reading what a file serves:

- [`model_load_checks.ts`](./model_load_checks.ts): `extractCheckedModel`, a
  compiled model's sources, queries, givens and gate usage, with every
  load-time gate check run on it. Called by the worker, `package/model.ts` and
  `compile/compile_source.ts`.
- [`source_extraction.ts`](./source_extraction.ts): sources and queries out of
  a `ModelDef` (`extractSourcesFromModelDef`, `collectSourceInfos`).
- [`model_info.ts`](./model_info.ts): `modelInfoOf` and `sourceInfoOf`, the
  API's model and source descriptions; `undescribableParameterDefaults`.
- [`model_projection.ts`](./model_projection.ts): hides the identities of
  unpublished sources from a definition. Used by `package/model.ts`.
- [`published_surface.ts`](./published_surface.ts): `publishedSurface`, the names a
  caller may reach in each file, from what the files export.
- [`model_policy.ts`](./model_policy.ts): `ModelPolicy`, what a `Model` is told
  by its owner; `PackageModelPolicy`, the one a `Package` fills.

Keeping what versions share in memory, and what each adds:

- [`version_facts.ts`](./version_facts.ts): `VersionFacts`, what one version
  has worked out about each model it reads (over its connections, tables and
  files), so none of it hangs on a model two versions share.

- [`model_cache.ts`](./model_cache.ts): `ModelCache`, compiled models and what
  a package's search builds from them, by key, under one limit in bytes. Over it,
  the one used longest ago leaves first, and one in use never leaves.
  `use(kept, run, signal)` reads each once for all who ask, and lets them go
  when `run` ends, a read fails or the caller leaves. `serverModelCache` makes the
  server's one, under `packageLoad.modelCacheMaxBytes`. Nothing serves from it yet.
- `model_maps_ratchet.spec.ts` lists every module-level weak map the server
  keeps by a model: such a map holds only what follows from the model.

Inspection compiles (compile a query to read facts, never run it):

- [`compile_facts.ts`](./compile_facts.ts): `compileFacts` and
  `compileFactsNow` return `CompileFacts`, which carries no SQL string;
  `readMetadata` is the one narrow way to hand a probe's SQL to a metadata
  reader. Used by `materialization/serve/`, `extracts/`, `entities/`,
  `compile/` and the load worker. Architecture rule K-1 in
  [`docs/materialization-architecture.md`](../../../../../docs/materialization-architecture.md).
- [`probe_compiler.ts`](./probe_compiler.ts): small probe queries that ask
  which givens, the current time or the time zone an expression depends on.
  Used by `materialization/plan/`.

Load findings (package warnings and refusals):

- [`annotation_near_miss.ts`](./annotation_near_miss.ts) and
  [`model_annotation_findings.ts`](./model_annotation_findings.ts): misspelled
  or misplaced annotation routes, run once per model by the worker.
- [`render_tag_targets.ts`](./render_tag_targets.ts) and
  [`render_tag_findings_cache.ts`](./render_tag_findings_cache.ts): which
  queries the render-tag check prepares, and its findings cached by result
  digest and validator version.
- [`physical_table_reads.ts`](./physical_table_reads.ts): the
  `physical-table-read-by-name` warning.
- [`author_sql_inventory.ts`](./author_sql_inventory.ts): the author SQL on
  DuckDB sources, which `duckdb/duckdb_lockdown.ts` judges.
- [`duckdb_old_sql.ts`](./duckdb_old_sql.ts): the
  warnings for a form in that SQL that a later release changes: `~` or `!~`, a
  lambda with `->`, and a division by zero.

## Domain model

- `CheckedModel`: what a compiled file serves (sources, queries, filters,
  givens, source infos), its non-fatal gate warnings (`GateLoadWarning`) and
  each gated entry point's gate field paths.
- `ModelPolicy`: discovery curation, the query boundary
  (`QueryBoundaryPolicy`), the sibling-file resolver, the stored-table
  snapshot and the materialized tables. A `PackageModelPolicy` starts
  fail-closed (every boundary refuses) until the `Package` sets its
  boundaries; a reload builds a fresh one and the `Package` adopts it.
  `ModelPolicy.standalone()` and `ModelPolicy.fixed()` serve a `Model` with no
  package.
- `CompileFacts`: the facts of one inspection compile, never its SQL.
- `AuthorSqlInventory`, `AnnotationFinding` and `PhysicalTableRead`: plain
  data the worker computes and ships with the serialized model.

## Architecture

The package-load worker compiles each file and runs the walks that read the
whole IR (`author_sql_inventory.ts`, `model_annotation_findings.ts`,
`render_tag_targets.ts`, the gate checks). It ships their answers with the
model, so the main thread does not walk the IR again. `model_load_checks.ts`
logs nothing, so it is safe in the worker; the caller reports its findings.

State is caches only: `model_annotation_findings.ts` memoizes per `ModelDef`
and by a digest of the notes, `render_tag_findings_cache.ts` holds a
bounded LRU (1024 entries), and `model_cache.ts` holds what its owner reads
through it. No locks, no persistence.

Dependencies in: `@malloydata/malloy`, `service/governance/` (the gate checks,
givens, filters), `service/core/` (annotations, Malloy text),
`service/reports/` (`report.ts`, `notebook.ts`), `materialization/domain/`
(plus one type from `materialization/serve/query_path.ts` in
`model_policy.ts`), `service/deprecated/malloynb` and the
[`ir/`](./ir/README.md) readers. Outside imports of other modules' internals
are allowlisted in `module_public.mjs`: `compile_facts.ts` reads
`entities/dim_index_entity_id.ts` and `extracts/storage_rewrite.ts`, and
`model_runtime.ts` reads `extracts/extract_rerooter.ts` and
`package/load/notebook_cell_wire.ts`.

Dependencies out: `service/package/` (the `Model`, the `Package`, the load
worker), `service/compile/`, `service/materialization/`, `service/extracts/`,
`service/entities/`, `service/governance/`, `service/query/`.

## Where to start reading

1. [`model_runtime.ts`](./model_runtime.ts): how one file is compiled.
2. [`model_load_checks.ts`](./model_load_checks.ts): what a compiled file
   serves and what refuses it.
3. [`model_policy.ts`](./model_policy.ts): what a `Model` is told by its
   owner.
4. [`compile_facts.ts`](./compile_facts.ts): inspection compiles.
