---
"@malloy-publisher/server": minor
---

Input contracts and stored tables: fewer spurious refusals, reasons on two 400/409s, and a retried contract read

- **A stored table is held to its column contract by the inputs' rule.** A column that reads now as a synonym of its recorded type (`INT8` for `BIGINT`, `character varying` for `text`), a lossless widening of it (reported as the warning `load-type-field-widened`), or, off Postgres, a collation in another case, holds as built. Before, it was `incompatible` (`column_retyped`, `collation_changed`), withdrawn and rebuilt. See [docs/materialization.md](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#the-column-contract-and-what-a-bind-checks).
