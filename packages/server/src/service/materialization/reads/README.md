# `materialization/reads/`

What a compiled expression reads: the fields an entry point's gates and row
scope read and the columns they are computed from, the strings a query's
result orders, groups or compares by. Each walk reads the compiled IR (through `governance/ir`)
and returns a value; none runs a query, reads a setting, logs or counts.

The plan and serve both read through these walks: serve's legs, admission and
verdicts at query and bind time, and the plan, through the host port's
`chainBuildStringReads`, for a chained build's compared strings, and directly
for one pure helper (`bareFieldPath`, read by the materialize planner).

## Modules

| Module                | Responsibility                                                                                                                                                                                                                                       | Read by                                                        |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| `gate_paths.ts`       | The field paths an expression reads, shared by the gate reads and the collation rule                                                                                                                                                                 | `read_walk.ts`, `string_paths.ts`, the rollup leg              |
| `string_paths.ts`     | Which compared paths are strings, and which collations a table read holds a column under, for the collation lookups                                                                                                                                  | `admission_lookup.ts`                                          |
| `gate_reads_types.ts` | The shape of what an entry point's gates and row scope read, shared by the gate reads and the collation rule                                                                                                                                         | `gate_reads.ts`, `admission_lookup.ts`                         |
| `string_uses.ts`      | How a condition compares the strings it reads: the one fail-closed rule both string walks judge a condition by                                                                                                                                       | `read_walk.ts`, `gate_reads.ts`                                |
| `stored_upstream.ts`  | Which stored upstream, by sourceID, a column a walk reached is read from                                                                                                                                                                             | `read_walk.ts`                                                 |
| `read_walk.ts`        | The one traversal engine both string walks drive: a source's fields, a stage's outputs, a query-shaped source's base and stages, whether the answer reads a source's own table, and the facts each walk records; a policy holds what differs by walk | `gate_reads.ts`, `result_reads.ts`, the plan (`bareFieldPath`) |
| `gate_reads.ts`       | What an entry point's row-level gates read, through the fields those are computed from, and those columns' stored types: the gate policy's entry points over `read_walk.ts`                                                                          | the served copy, the rollup leg, the router, the serve verdict |
| `result_reads.ts`     | Which strings a query's result orders, groups or compares for equality by, its conditions judged by `string_uses.ts`, for the check that a stored copy answers them as its source does: the result policy's entry point over `read_walk.ts`          | the admission shell                                            |

## Dependency rule

May import: `domain/`, `governance/ir`, and the server's
`authorize_routes.ts`, `gate_classification.ts`, `query_text.ts`,
`malloy_lexer_core.ts` and `malloy_text.ts` (rule R11). Imported by `serve/`,
the facade and the materialize planner (`bareFieldPath` only), and otherwise
reached by the plan through the host port; never imports any of them.
