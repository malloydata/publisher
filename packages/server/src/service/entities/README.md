# Entities

The **entities report**: what each model file of a loaded package declares,
put in the form an indexer can read. It covers public fields (dimensions,
measures, views, joins, columns), per-source facts (gates, givens, filters,
joins), source schemas, and the `#(index)` dimensions' fingerprints and upstream
build IDs. It is served as `GET …/packages/{pkg}/entities`
([`docs/api-overview.md`](../../../../../docs/api-overview.md)) and feeds
retrieval's catalog. It is a derived, read-only property of one loaded package
version (a Copy, `Package`, in
[server-domain.md §1.1](../../../../../docs/design/server-domain.md#11-the-tree-sd-k-d1)).
It is computed at load before any manifest is bound, and it is frozen on the
Copy until the next load.

## The model

**Two phases, one function each.**

1. **Plan** (`plan.ts`, `planModelFileEntities`). This is the heavy half, and
   it covers everything about a compiled file that does not depend on which of
   its sources the query route runs: the walk over explores and fields, the
   `#(index)` fingerprints, and the recorded index upstreams. The package-load
   worker runs it after each compile, so a load spends none of it on the main
   thread. A `ModelEntitiesPlan` crosses the worker boundary by structured
   clone, so it holds plain data and records no metrics. Under a query boundary
   the plan takes the descents that depend on queryability provisionally and
   guards what it finds below them (`Guarded<T>`, `BoundaryDescents`).
2. **Resolve** (`extract.ts`, `extractPackageEntities` and
   `resolveModelEntities`). This runs on the main thread against the
   **`EntitiesQueryRoute`**, which the Copy answers (`Package.entitiesQueryRoute`).
   The route says whether a boundary is active, whether the route admits a
   source (`Model.admitsSourceByName`), whether a file is a served report, and
   which served source a report's source is built on. The extraction never
   re-derives the queryability rule. It asks. A file the worker left past
   its budget, or whose plan does not hold for the route, is planned here.
   `advertisedQueryability` is the one deliberate difference from the
   route. A served report's sources are marked not queryable and name the
   source they are served from, so a search shows one `orders`, not one per
   report.

`to_api.ts` turns the internal shapes (`internal_types.ts`, snake_case on
an entity, never on the wire as is) into the `ModelEntities` payload, sorted by
model path. `Package.computeEntities` stores it frozen, with
`indexedDimensions` and the findings.

**Findings, not failures.** An annotation an index cannot honor is reported as
an `EntitiesFinding` and left out of the entities. Examples are a required
`#(filter)` on a missing or non-public dimension, or `#(index)` on a
parameterized source. The load warns with a stable code
(`entitiesFindingCode`) and still serves. Any other failure lands on that file's
result, so one file never hides the rest.

**`#(index)` dimensions.** `dim_index_entity_id.ts` computes the
compile-derived inputs to a stable id. These are a canonical fingerprint query
and the sha of its compiled SQL. A host derives the id from them with its own
identifiers. Every other entity keeps a per-run random id.
`index_reach_record.ts` compiles the fingerprint query a second time against a
manifest that misses every lookup and records each build ID Malloy asks for. Those
are the stored tables the dimension may be substituted under, transitively.
The result is `BuildPlan.indexes`.

**Gates are reported, never decided.** `access_gates.ts` resolves which
`#(authorize)` and `#(access_filter)` gates apply to a source as an entry point,
using the query path's own routing and grammar (`authorize.ts`,
`authorize_grammar.ts`, `governance/gate_plan.ts`).

There is no lock and no state beyond the per-run model-text cache
(`withModelTextCache`, scoped to one extraction so concurrent loads never share
it).

## Map

| File                        | Holds                                                                                                              |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `extract.ts`                | `extractPackageEntities`, `EntitiesQueryRoute`, resolve against the route, `advertisedQueryability`, finding codes |
| `plan.ts`                   | `planModelFileEntities`: the worker-side plan, its findings and reasons                                            |
| `source_extraction.ts`      | The per-source walk: fields, joins and their metadata, givens, filters, gates, guarded descents                    |
| `explore_walk.ts`           | Explore-tree walk, source-name composition, queryability guards and boundary descents                              |
| `field_helpers.ts`          | Per-field reads: access modifier, type, doc, tags, hidden; `FileURLReader`                                         |
| `access_gates.ts`           | Which `#(authorize)` and `#(access_filter)` gates apply to a source, and their terms                               |
| `filters.ts`                | A source's `#(filter)` notes across its `extend` chain                                                             |
| `dim_index_discovery.ts`    | Which dimensions need a fingerprint, the dim-index refusals, gate terms for them                                   |
| `dim_index_entity_id.ts`    | The fingerprint query and its compiled-SQL hash                                                                    |
| `index_reach_record.ts`     | The build IDs an `#(index)` dimension's query reaches (`BuildPlan.indexes`)                                        |
| `model_text.ts`             | The Malloy text a source or field was declared with, with the per-run cache                                        |
| `source_info_serializer.ts` | An explore as `SourceInfo` (`sourceSchemas`)                                                                       |
| `internal_types.ts`         | The extraction's internal shapes                                                                                   |
| `to_api.ts`                 | Internal shapes to the `GET …/entities` payload                                                                    |
| `test_support.ts`           | Spec-only: compile a throwaway package and extract it                                                              |

## Seams

- **Depends on:** `service/model/compile_facts.ts`, `model/ir/prepared_query.ts`
  and `materialization/domain/index_upstreams.ts` (plan and index reach);
  `service/authorize*.ts` and `governance/gate_plan.ts` (gates);
  `service/governance/given.ts`, `filter.ts`, `annotation_reader.ts`, `index_note.ts`,
  `motly.ts`, `malloy_lexer_core.ts`, `malloy_text.ts` (reading notes and text);
  `package_load_metrics.ts`. It imports `Package` only as the route interface
  it defines, never the class.
- **Depended on by:** `service/package/package.ts` (computes and holds the report);
  `service/package/load/package_load_worker.ts` and `protocol.ts` (the plan);
  `service/model/compile_facts.ts` (the fingerprint). `access_gates.ts` is also read
  by `service/package/model.ts`, `controller/model.controller.ts`,
  `retrieval/model/catalog.ts` and `package_entities.ts`.
- **Placement:** `access_gates.ts` is a gate reader the query side and
  retrieval use, apart from this report. Its only tie here is that
  `source_extraction` and `dim_index_discovery` share it.
