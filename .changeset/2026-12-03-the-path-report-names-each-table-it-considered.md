---
"@malloy-publisher/server": patch
---

The path report names each table it considered

**[feature] Each `considered` entry in a query's path report carries `sourceName`, and a rollup's carries `grain`.** `sourceName` is the source the table materializes, or for a rollup the source it rolls up, as `notConsidered` already names it; `grain` is the rollup's grain dimensions, so two rollups of one source skipped for different reasons can be told apart. Both are optional and additive. Neither is given for a source the caller cannot list, nor for a persisted view's or named query's table. A `private` or `internal` grain dimension is left out of `grain`, and a rollup of a source with a row-level gate, or one read past an entry point's gate, carries no `grain` at all, since a gate's fields are grain dimensions and the report never names what a gate reads. MCP `execute_query`'s `firstSkip` now prefers, after the source's own table, a rollup skipped for `MISSING_FIELD`, the one reason that says its grain covered the query, then another rollup's skip, with `GRAIN_TOO_COARSE` last: with four rollups of one source, three too coarse and one missing the measure asked for, it named a too-coarse one, and now names the missing measure.

Covers #2182
