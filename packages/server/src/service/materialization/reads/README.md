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

| Module                | Responsibility                                                                                                                                                                         | Read by                                                                                                                                                                 |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `gate_paths.ts`       | The field paths an expression reads, shared by the gate reads and the collation rule                                                                                                   | `gate_reads.ts`, `string_paths.ts`, the admission lookups, the rollup leg's zone check                                                                                  |
| `string_paths.ts`     | Which compared paths are strings, and which collations a table read holds a column under, for the collation lookups                                                                    | `admission_lookup.ts`                                                                                                                                                   |
| `gate_reads_types.ts` | The shape of what an entry point's gates and row scope read, shared by the gate reads and the collation rule                                                                           | `gate_reads.ts`, `result_reads.ts`, the admission lookups, read admission, the scope facts                                                                              |
| `string_uses.ts`      | How a condition compares the strings it reads: the one fail-closed rule both string walks judge a condition by                                                                         | `gate_reads.ts`, `result_reads.ts`                                                                                                                                      |
| `stored_upstream.ts`  | Which stored upstream, by sourceID, a column a walk reached is read from                                                                                                               | `result_reads.ts`, `gate_reads.ts`, the scope facts                                                                                                                     |
| `gate_reads.ts`       | What an entry point's row-level gates read, through the fields those are computed from, and those columns' stored types                                                                | the facade, read admission and its lookups, the scope facts, the served copy's checks, the rollup leg's gates and zone check, the materialize planner (`bareFieldPath`) |
| `result_reads.ts`     | Which strings a query's result orders, groups or compares for equality by, its conditions judged by `string_uses.ts`, for the check that a stored copy answers them as its source does | read admission (`serve/read_admission.ts`)                                                                                                                              |

## Dependency rule

May import: `domain/`, `governance/ir`, and the server's
`authorize_routes.ts`, `gate_classification.ts`, `query_text.ts`,
`malloy_lexer_core.ts` and `malloy_text.ts` (rule R11). Imported by `serve/`,
the facade and the materialize planner (`bareFieldPath` only), and otherwise
reached by the plan through the host port; never imports any of them.
