# `materialization/reads/`

What a compiled expression reads: the fields an entry point's gates and row
scope read and the columns they are computed from, the strings a query's
result orders, groups or compares by, and the strings a chained `storage=`
build compares. Each walk reads the compiled IR (through `governance/ir`)
and returns a value; none runs a query, reads a setting, logs or counts.

The plan and serve both read through these walks: serve's legs, admission and
verdicts at query and bind time, and the plan, through the host port's
`chainBuildStringReads`, for a chained build's compared strings.

## Modules

| Module                  | Responsibility                                                                                                                                                                | Read by                                                        |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| `gate_paths.ts`         | The field paths an expression reads, shared by the gate reads and the collation rule                                                                                          | `gate_reads.ts`, `string_paths.ts`, the rollup leg             |
| `string_paths.ts`       | Which compared paths are strings, and which collations a table read holds a column under, for the collation lookups                                                           | `admission_lookup.ts`                                          |
| `gate_reads_types.ts`   | The shape of what an entry point's gates and row scope read, shared by the gate reads and the collation rule                                                                  | `gate_reads.ts`, `admission_lookup.ts`                         |
| `stored_upstream.ts`    | Which stored upstream, by sourceID, a column a walk reached is read from                                                                                                      | `result_reads.ts`, `gate_reads.ts`                             |
| `gate_reads.ts`         | What an entry point's row-level gates read, through the fields those are computed from, and those columns' stored types                                                       | the served copy, the rollup leg, the router, the serve verdict |
| `result_reads.ts`       | Which strings a query's result orders, groups or compares for equality by, for the check that a `storage=` copy answers them as its source does                               | the admission shell                                            |
| `chain_string_reads.ts` | The strings a `storage=` build over stored upstreams compares, read at plan from the author's compile (`domain/string_reads.ts` judges them against the upstreams' contracts) | the plan (through the facade and the package-load worker)      |

## Dependency rule

May import: `domain/`, `governance/ir`, and the server's
`authorize_routes.ts`, `gate_classification.ts`, `query_text.ts`,
`malloy_lexer_core.ts` and `malloy_text.ts` (rule R11). Imported by `serve/`
and the facade, and reached by the plan through the host port; never imports
any of them.
