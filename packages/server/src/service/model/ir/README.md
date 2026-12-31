# ir

## Purpose

Where the server reads Malloy's compiled IR. Malloy keeps its model, source
and query definitions in compiler-internal slots (`_modelDef`, `_sourceDef`,
`_explore`, `_query`). The structural facts the rest of the server needs are
read here, so a Malloy upgrade that moves a slot breaks this directory first.

It reads and answers; it does not decide. What a fact means for serving,
building or governing a query is decided by its callers: `materialization/`,
`extracts/`, `inputs/`, `governance/` and `query/`.

Materialization holds the boundary with its IR ratchets
([`layer_rules.spec.ts`](../../materialization/layer_rules.spec.ts)): no read of
the compiler slots outside this directory, and no walk over a compiled query
or source outside it but in `materialization/reads/` and a frozen list of
today's walks (`RATCHET_IR_WALKS` in
[`materialization_allowlists.mjs`](../../../../materialization_allowlists.mjs)).
Both ratchets cover `service/extracts/` too.

## Interface

**Public files:** every file (an open library).

`service/model` is an open library in
[`module_public.mjs`](../../../../module_public.mjs), and `ir/` is part of it.

| Module                                               | Answers                                                                                                                                                                      | Read by                                                                                           |
| ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| [`compiled_model.ts`](./compiled_model.ts)           | The compiler-internal slots of a compiled model or persist source; a source's declared primary key; the time zone a source or stage sets; whether a definition reads a given | materialization (plan, run, serve), extracts, governance, `model/probe_compiler.ts`               |
| [`source_graph.ts`](./source_graph.ts)               | The source chain: what a source extends, renames or is a query over, what it reaches, and its joins and their keys                                                           | materialization (plan, serve, text), governance, `model/source_extraction.ts`, `package/`         |
| [`prepared_query.ts`](./prepared_query.ts)           | A prepared query's shape: its stages, the givens it reads, its run target, whether it sets a time zone or reads raw SQL, what it reads through joins                         | materialization, governance, query, entities, extracts, `model/probe_compiler.ts`                 |
| [`declared_notes.ts`](./declared_notes.ts)           | The annotation notes a source's own statement wrote, not ones it inherits                                                                                                    | materialization (plan), `query/index_query_guard.ts`                                              |
| [`fields.ts`](./fields.ts)                           | A compiled struct's fields and the names they go by, by name or through a join path                                                                                          | materialization (reads, serve, text), `retrieval/search/`                                         |
| [`array_query.ts`](./array_query.ts)                 | Queries over array fields                                                                                                                                                    | materialization (plan, serve), governance, `package/`, `retrieval/model/catalog.ts`               |
| [`pair_flat_query.ts`](./pair_flat_query.ts)         | Whether a query over a pair table reads it as live reads its `join_many`                                                                                                     | materialization (the served copy)                                                                 |
| [`joined_field_output.ts`](./joined_field_output.ts) | The output fields a query reads through a join                                                                                                                               | materialization (the served copy, rollup variants)                                                |
| [`measure_aggregates.ts`](./measure_aggregates.ts)   | The aggregates a measure expression is built from                                                                                                                            | the rollup planner                                                                                |
| [`key_type.ts`](./key_type.ts)                       | The type each side of a join key's equality compares in, and whether the two provably compare in one type                                                                    | materialization (plan, serve), `source_graph.ts`                                                  |
| [`source_reads.ts`](./source_reads.ts)               | The warehouse tables a persist source's build reads; unknown for author SQL                                                                                                  | materialization (plan, run, serve), `column_reads.ts`                                             |
| [`column_reads.ts`](./column_reads.ts)               | The columns a compiled model depends on, per table, `virtual()` handle and `.sql()` source: what a version's inferred contract covers                                        | `inputs/`, `materialization/plan/text_addresses.ts`, `package/`                                   |
| [`source_root.ts`](./source_root.ts)                 | What a compiled source is rooted on (a query, a table, or neither), and what a copy of its rows cannot carry                                                                 | `extracts/` (the `storage=` rewrite, the extract binder), `column_reads.ts`                       |
| [`reached_sources.ts`](./reached_sources.ts)         | What a compiled query or source reaches: its `sourceID`s and compiled sources, by one walk                                                                                   | `inputs/`, `query/`, `materialization/plan`                                                       |
| [`extract_query_shape.ts`](./extract_query_shape.ts) | An extract query's output columns: each one's Malloy text, the table or SQL column it projects, and the aggregate it computes                                                | `extracts/` (the describe per dialect, the binder)                                                |
| [`extract_view_reads.ts`](./extract_view_reads.ts)   | Which views an extract's compiled query reaches, by declaring source, and whether as a call at its head or another way                                                       | `extracts/extract_binding.ts`                                                                     |
| [`sql_embeds.ts`](./sql_embeds.ts)                   | A `sql_select`'s `%{ … }` embeds and the source structs each reads                                                                                                           | `governance/sql_embed_gates.ts`, `materialization/serve/sql_embed_reads.ts`, `text/source_map.ts` |

## Domain model

It owns no records and no state. Its types are read-only views of the IR,
named for what a caller asks: `PreparedQueryView` (the slots of a prepared
query), `SourceBaseEdge` and `SourceJoin` (one hop of a source chain, one
join), `KeyType` (a join key's compare type), `TableRead` and `InputRead`
(what a build or a model reads), `SourceRoot` and `Uncarried` (what a source
is rooted on, what a copy loses), `ExtractDescribeColumn` (one extract output
column), `ViewRead` (one view an extract reaches).

## Architecture

Every module reads only what it is handed. There is no lock and no
persistence. The only state is memoization keyed weakly on the IR objects
themselves (`WeakMap`s in `source_graph.ts`, `declared_notes.ts` and
`array_query.ts`). `noteGovernsAccess` lets the package-load worker's answer
for `governsAccess` be recorded on the main thread's copy, so the main thread
does not walk the model again. `readPreparedQuery` and `runTargetSourceOf` are
async only because they call the runnable's own `getPreparedQuery()`.

Dependencies in: `@malloydata/malloy` types, `service/core/annotations/` (to
read a note's route), `service/core/source_identity.ts`, and from
materialization only `materialization/domain/` (`query_shaped.ts`). Lint rule
R9 holds that last one, and R3 forbids importing `service/package/model.ts`
([`eslint.config.mjs`](../../../../eslint.config.mjs)).

Dependencies out: see the "Read by" column. The heaviest readers are
`materialization/` and `governance/`.

## Where to start reading

1. [`compiled_model.ts`](./compiled_model.ts): the slot readers everything
   else builds on.
2. [`prepared_query.ts`](./prepared_query.ts): how a compiled query is read.
3. [`source_graph.ts`](./source_graph.ts): how a source's chain and joins are
   read.
