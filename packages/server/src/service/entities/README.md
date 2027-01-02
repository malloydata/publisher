# entities

## Purpose

The **entities report**: what each model file of a loaded package declares,
in the form an indexer can read. It covers public fields (dimensions,
measures, views, joins, columns), per-source facts (gates, givens, filters,
joins), source schemas, and the `#(index)` dimensions' fingerprints and
upstream build IDs. It is served as `GET …/packages/{pkg}/entities`
([`docs/api-overview.md`](../../../../../docs/api-overview.md)) and feeds
retrieval's catalog.

It is a derived, read-only property of one loaded package version (a Copy,
`Package`, in
[server-domain.md §1.1](../../../../../docs/design/server-domain.md#11-the-tree-sd-k-d1)).
It is computed at load, before any manifest is bound, and frozen on the Copy
until the next load.

It reports gates; it never decides them. Which gates apply to a source is
read from `service/governance/access_gates.ts`, the same reader the query
side and retrieval use. Queryability is asked of the package's query route,
never re-derived here.

## Interface

**Public files:** `extract.ts`, `plan.ts`, `to_api.ts` and `hidden_targets.ts`.

Each, as [`module_public.mjs`](../../../module_public.mjs) declares it:

- [`plan.ts`](./plan.ts): `planModelFileEntities` and `ModelEntitiesPlan`.
  Called by `service/package/load/package_load_worker.ts`; the plan type
  crosses `package/load/protocol.ts`.
- [`extract.ts`](./extract.ts): `extractPackageEntities`,
  `EntitiesQueryRoute`, `entitiesFindingCode`. Called by
  `service/package/package.ts`.
- [`to_api.ts`](./to_api.ts): `toApiEntities`, the internal shapes as the
  `ModelEntities` payload. Called by `service/package/package.ts`.
- [`hidden_targets.ts`](./hidden_targets.ts): `entitiesWithoutHiddenTargets`, the
  report as the default read shows it, each join to a hidden source cut.

Allowlisted outside imports of internals (`module_public.mjs`):
`package/package.ts` reads `explore_walk.ts`, `index_reach_record.ts` and
`internal_types.ts`; `governance/access_gates.ts` reads `internal_types.ts`;
`model/compile_facts.ts` reads `dim_index_entity_id.ts`. Specs share
[`test_helpers/entities_support.ts`](../../test_helpers/entities_support.ts).

## Domain model

- `ModelEntitiesPlan`: the worker-side plan of one compiled file. Plain data,
  so it crosses the worker boundary by structured clone; it records no
  metrics. Under a query boundary it takes the descents that depend on
  queryability provisionally and guards what it finds below them
  (`Guarded<T>`, `BoundaryDescents`).
- `EntitiesQueryRoute`: what the Copy answers (`Package.entitiesQueryRoute`):
  whether a boundary is active, whether the route admits a source
  (`Model.admitsSourceByName`), whether a file is a served report, and which
  served source a report's source is built on.
- `EntitiesFinding`: an annotation an index cannot honor, such as a required
  `#(filter)` on a missing or non-public dimension, or `#(index)` on a
  parameterized source. It is reported and left out of the entities; the load
  warns with a stable code (`entitiesFindingCode`) and still serves. Any
  other failure lands on that file's result, so one file never hides the
  rest.
- The internal shapes ([`internal_types.ts`](./internal_types.ts)), snake_case
  on an entity, never on the wire as they are.

## Architecture

**Two phases, one function each.**

1. **Plan** ([`plan.ts`](./plan.ts), `planModelFileEntities`). Everything
   about a compiled file that does not depend on which of its sources the
   query route runs: the walk over explores and fields, the `#(index)`
   fingerprints and the recorded index upstreams. The package-load worker
   runs it after each compile, unless the load is past its soft deadline, so
   a load spends none of it on the main thread.
2. **Resolve** ([`extract.ts`](./extract.ts), `extractPackageEntities` and
   `resolveModelEntities`). Runs on the main thread against the
   `EntitiesQueryRoute`. A file the worker left unplanned, or whose plan does
   not hold for the route, is planned here. `advertisedQueryability` is the
   one deliberate difference from the route: a served report's sources are
   marked not queryable and name the source they are served from, so a
   search shows one `orders`, not one per report.

`to_api.ts` sorts the result by model path. `Package.computeEntities` stores
it frozen, with `indexedDimensions` and the findings.

**`#(index)` dimensions.** [`dim_index_entity_id.ts`](./dim_index_entity_id.ts)
computes the compile-derived inputs to a stable id: a canonical fingerprint
query and the sha of its compiled SQL. A host derives the id from them with
its own identifiers; every other entity keeps a per-run random id.
[`index_reach_record.ts`](./index_reach_record.ts) compiles the fingerprint
query again against a manifest that misses every lookup and records each
build ID Malloy asks for: the stored tables the dimension may be substituted
under, transitively. The result is `BuildPlan.indexes`.

| File                                                       | Holds                                                                                           |
| ---------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| [`extract.ts`](./extract.ts)                               | Resolve against the route, `advertisedQueryability`, finding codes                              |
| [`plan.ts`](./plan.ts)                                     | The worker-side plan, its findings and reasons                                                  |
| [`source_extraction.ts`](./source_extraction.ts)           | The per-source walk: fields, joins and their metadata, givens, filters, gates, guarded descents |
| [`explore_walk.ts`](./explore_walk.ts)                     | Explore-tree walk, source-name composition, queryability guards and boundary descents           |
| [`field_helpers.ts`](./field_helpers.ts)                   | Per-field reads: access modifier, type, doc, tags, hidden; `FileURLReader`                      |
| [`filters.ts`](./filters.ts)                               | A source's `#(filter)` notes across its `extend` chain                                          |
| [`dim_index_discovery.ts`](./dim_index_discovery.ts)       | Which dimensions need a fingerprint, the dim-index refusals, gate terms for them                |
| [`dim_index_entity_id.ts`](./dim_index_entity_id.ts)       | The fingerprint query and its compiled-SQL hash                                                 |
| [`index_reach_record.ts`](./index_reach_record.ts)         | The build IDs an `#(index)` dimension's query reaches                                           |
| [`model_text.ts`](./model_text.ts)                         | The Malloy text a source or field was declared with, with the per-run cache                     |
| [`source_info_serializer.ts`](./source_info_serializer.ts) | An explore as `SourceInfo` (`sourceSchemas`)                                                    |
| [`internal_types.ts`](./internal_types.ts)                 | The extraction's internal shapes                                                                |
| [`to_api.ts`](./to_api.ts)                                 | Internal shapes to the `GET …/entities` payload                                                 |

There is no lock and no persistence. The only state is the model-text cache
(`withModelTextCache`, an `AsyncLocalStorage` scoped to one extraction, so
concurrent loads never share it).

Dependencies in: `model/compile_facts.ts`, `model/ir/prepared_query.ts` and
`materialization/domain/index_upstreams.ts` (plan and index reach);
`governance/access_gates.ts` (gates); `governance/given.ts` and
`governance/filter.ts`; `core/annotations/` (`annotation_reader`, `motly`,
`index_note`), `core/malloy_lexer_core.ts`, `core/malloy_text.ts`;
`address/digest.ts`; `package_load_metrics.ts`. It does not import
`service/package/`: the Copy implements `EntitiesQueryRoute`, which is
defined here.

Dependencies out: `service/package/package.ts` (computes and holds the
report); `service/package/load/` (the plan, in the worker);
`model/compile_facts.ts` (the fingerprint); `governance/access_gates.ts`
(internal types).

## Where to start reading

1. [`extract.ts`](./extract.ts): the route interface and the resolve loop.
2. [`plan.ts`](./plan.ts): what the worker computes.
3. [`source_extraction.ts`](./source_extraction.ts): the per-source walk.
4. [`dim_index_entity_id.ts`](./dim_index_entity_id.ts) and
   [`index_reach_record.ts`](./index_reach_record.ts): the `#(index)` side.
