# `materialization/serve/`

Turns committed manifest entries into what a query may read, and answers a
query from a stored table or declines. Four legs answer: the view leg (a
persisted view called exactly), the query leg (a persisted named query called
exactly), the rollup leg, and the served copy (the author's source re-rooted on
its stored table, gates and all). Served equals live, rows, result types and
annotations, or the leg declines and the query is answered live.

Whether an answer a leg produced is used is one decision, `admitRead`
(`domain/admission.ts`): the row scope, the caller's own filters, the result's
order and grouping, and, past an entry-point gate, the gate policy, exactness,
zone and collation. `read_admission.ts` is its shell: it gathers the facts the
decision asks for, each only when asked. Collation is judged by
`admission_lookup.ts` (`collationLookup`) from what the bind and the build
recorded; no query reads the warehouse for it.

## Modules

| Module                       | Responsibility                                                                                                                                                                                                                                                                      | Read by                                                                 |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| `scope_facts.ts`             | What each named source's gates and row scope read, and its gate and composite flags, recorded at every bind commit for read admission's lookups                                                                                                                                     | `model.ts` (the bind commit), `read_admission.ts`                       |
| `served_copy.ts`             | The re-root rewriter: a persisted source's declaration pointed at its stored table                                                                                                                                                                                                  | the served copy, the rollup and view legs, containment                  |
| `served_copy_config.ts`      | The config a served copy compiles with: the package's connections under its own config, carrying only the extract guard                                                                                                                                                             | `served_copy_serve.ts`                                                  |
| `served_copy_serve.ts`       | The served copy as a leg: compile, guard each re-root, answer or decline                                                                                                                                                                                                            | `model.ts`, `query_serving.ts`, the facade, the rollup leg              |
| `served_copy_columns.ts`     | The served copy's column planning: the `type:` columns a re-root declares of its stored table, the joins it inlines as records, its big-integer reads, and how a left-out column is named                                                                                           | `served_copy_serve.ts`                                                  |
| `served_copy_pairs.ts`       | The served copy's pair tables: which pairs a query reads, the checks before one answers, and the re-root that reads a join through its pair                                                                                                                                         | `served_copy_serve.ts`                                                  |
| `served_copy_compiler.ts`    | The served copy's compile passes: each step down a re-root's ladder when the copy does not compile or loses what live has, and the problems they leave                                                                                                                              | `served_copy_serve.ts`                                                  |
| `served_copy_types.ts`       | The served copy's shared shapes: a compiled copy, one answer in progress, a copy's problem                                                                                                                                                                                          | the served copy, its answer checks                                      |
| `served_copy_checks.ts`      | The served copy's answer-time checks: decline a query the copy would not answer as live does (no re-rooted table read, an opted-out source, another time zone, a record join's grain or annotations, a gate column left out)                                                        | the served copy                                                         |
| `served_copy_lanes.ts`       | The served copy's compile cache: per lane, which compiled copy a request reuses, rebinds, joins or starts, and which one a lane keeps                                                                                                                                               | the served copy                                                         |
| `served_copy_containment.ts` | A re-root that fails to compile steps that source alone back to live                                                                                                                                                                                                                | the served copy                                                         |
| `sql_embed_reads.ts`         | Which stored sources a `.sql()` source embeds bare (`%{ x }`), which the copy leaves as written alone (`sql_embed_bare`)                                                                                                                                                            | `served_copy_serve.ts`                                                  |
| `bindings.ts`                | How serving reads a bound table: its quoted path, the virtual map, whether SQL reads a table (failing closed for gates), `#@ -persist`                                                                                                                                              | the served copy, the rollup and view legs, the bind, extract bindings   |
| `composite_member.ts`        | Whether a served answer resolves a composite source to the member live resolves it to                                                                                                                                                                                               | the served leg (`leg.ts`)                                               |
| `read_admission.ts`          | The admission shell: per query, gathers the facts `admitRead` decides a stored answer by, the collation probes through a port, and maps its verdict to the router's terms                                                                                                           | `query_serving.ts`                                                      |
| `compile_timing.ts`          | What the legs report of their compiles for the query pipeline to count: each served-copy pass, on a load worker or inline, and each view, query or rollup variant, with how long it took                                                                                            | the served copy, the view, query and rollup legs, `query_serving.ts`    |
| `query_walks.ts`             | What admission reports for the query pipeline to count: each walk of the IR for a fact a compile or bind did not record                                                                                                                                                             | `query_serving.ts`                                                      |
| `source_capability.ts`       | How each source of a model compares its strings live, read at every bind and kept with the model's runtime, for read admission's lookups                                                                                                                                            | `model.ts`, the admission lookups                                       |
| `admission_lookup.ts`        | The collation probe port answered by lookups: the source side from what the bind read (`source_capability.ts`), the stored side from each table's column contract (a column read through a query-shaped base by its stored upstream's, when the table records it was built over it) | `query_serving.ts` through the admission shell                          |
| `bind.ts`                    | The bind: committed entries joined to the plan as bindings and database entries, and what it declines                                                                                                                                                                               | the facade                                                              |
| `native_schema_notices.ts`   | The database tables bound with no captured warehouse type for a big-integer column (`database-native-type-missing`)                                                                                                                                                                 | the facade                                                              |
| `leg.ts`                     | A leg (`{ kind, applies, attempt }`), the legs for one pin (`makeLegs`), and the `Answer` every report of a query reads                                                                                                                                                             | the query pipeline (`model_serving.ts`, `query_serving.ts`)             |
| `rollup_variants.ts`         | The rollup leg                                                                                                                                                                                                                                                                      | `model.ts`, `query_serving.ts`                                          |
| `rollup_gates.ts`            | The rollup leg's gate proofs: a variant past an entry-point gate or a re-applied given-reading term answers only when its gates are provably live's                                                                                                                                 | `rollup_variants.ts`                                                    |
| `rollup_zone.ts`             | The rollup leg's time-zone rule: whether a query that sets its own `timezone:` may read a rollup built in the model's zone                                                                                                                                                          | `rollup_variants.ts`                                                    |
| `rollup_variant_text.ts`     | The Malloy text of a rollup variant's query model: its flag line and imports, and the source declared over the rollup                                                                                                                                                               | `rollup_variants.ts`                                                    |
| `refinement_chains.ts`       | Which sources a source refines, across the package's files: the one chain the served copy's reach, the rollup leg and the serve verdict read                                                                                                                                        | `served_copy_serve.ts`, `rollup_variants.ts`                            |
| `join_rollup.ts`             | Answering a joined source's measures from its rollup through the join                                                                                                                                                                                                               | the rollup leg                                                          |
| `view_variants.ts`           | The view leg, and the variant pieces the query leg shares                                                                                                                                                                                                                           | `model.ts`, `query_serving.ts`, the query leg                           |
| `query_variants.ts`          | The query leg: persisted named queries, over the view leg's columns, regroup rule and table lookup                                                                                                                                                                                  | `leg.ts` (re-exported for `model.ts`)                                   |
| `run_target.ts`              | The name a query's run target is read under when it is a source the model names unchanged, imported ones included: the view, query and rollup legs answer only such a call                                                                                                          | the view, query and rollup legs                                         |
| `stored_typed_source.ts`     | The typed source a persisted result's stored table is read through                                                                                                                                                                                                                  | the view and query legs                                                 |
| `variant_compile_cache.ts`   | One leg's compiled variants by key: shared in flight, failures kept, cleared per context and bindings, bounded                                                                                                                                                                      | the view, query and rollup legs                                         |
| `declaring_file_variant.ts`  | The declaring-file overlay the rollup and view legs compile a caller's text over                                                                                                                                                                                                    | the rollup and view legs                                                |
| `author_imports.ts`          | The `import` lines a variant writes so a caller's text compiles unchanged                                                                                                                                                                                                           | the declaring-file variant, the rollup leg                              |
| `serve_verdict.ts`           | Whether each persisted source can be served, and why not                                                                                                                                                                                                                            | `model.ts`, the facade                                                  |
| `query_path.ts`              | The path report: which leg answered, what it read, why the others declined                                                                                                                                                                                                          | `model.ts`, `model_policy.ts`, `query_serving.ts`, the facade, the legs |

### `collation/`

The collation reads behind the bind's source capability and the build's
column contract, one reader per Malloy dialect whose strings can be read. A
reader sends SQL through a `CatalogIO` (`collation/catalog_io.ts`) built over a
connection, and never holds one; the lookups' shared path steps are `reads/string_paths.ts`; the policy (what an equality or an ordering
needs, failing closed and the refusal text) is `admission_lookup.ts`'s.

| Module                    | Responsibility                                                                                                                                                                                                                              |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `collation/catalog_io.ts` | What a read goes through (`CatalogIO`: rows, and a BigQuery driver's answers), what it gives (`Collation`), and a dialect's reader (`CollationReader`)                                                                                      |
| `collation/duckdb.ts`     | The DuckDB dialect's reader: a source and a stored table compare bytes unless the instance sets a `default_collation` or a `COLLATE` appears in the SQL or a definition it holds                                                            |
| `collation/postgres.ts`   | The Postgres dialect's reader: a column's collation through `pg_collation_for`, a table's from its catalog, the database default, and each one's resolved identity (by provider and locale, never by name)                                  |
| `collation/bigquery.ts`   | The BigQuery dialect's catalog reads: a project's collated datasets by region, the types of the tables a query reads, a dataset's tables with their collated paths; each kept in the caller's per-runtime, per-bind map until the next bind |
| `collation/index.ts`      | The readers by Malloy dialect (`collationReaderOf`); a dialect with none has no readable collation. Each reader's scope (instance, column, dataset) agrees with its `stringCollation` fact                                                  |

## Dependency rule

May import: `domain/`, `text/`, `reads/`, governance's gate collection and
`filter_binding_guard`. Must not import `plan/` or `run/` (rule R8). Emits no
metrics; three modules log a failed compile once per variant, then at debug
(H5 lists them). The one warehouse read is the collation probe, behind its
port. The edges that remain are listed, each with the step that removes it,
in `materialization_allowlists.mjs`.

Every leg reads tables through one pin (`domain/binding.ts`): the query
pipeline pins the model's snapshot once, before routing, and passes it to each
leg, the run and the path report. No module here reads the clock or holds
bindings of its own; a leg's compile cache follows the snapshot's bindings by
identity. The served copy's is keyed instead on what its compile reads of the
bindings it may read (everything but their freshness), so a rebind that moves
only a table's data-as-of instant reuses the compiled copy, rebound to the
pin's bindings.

The served copy compiles each pass on the package-load worker when one is
ready and idle (`package_load/served_copy_compile.ts`, through the host's
`compileElsewhere`), and hydrates the compiled model here; with no worker free,
or a job that fails, the pass compiles inline. The worker's compile is the
inline one, so the copy, its gates and its answers are the same either way.

## Where things are added

A new leg is one module here implementing `Leg` (`leg.ts`), an entry in
`makeLegs`, and rows in `domain/leg_decline.ts`.
