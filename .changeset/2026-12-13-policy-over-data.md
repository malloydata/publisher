---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": patch
---

Every query reaches SQL only after policy, by type

**[change] A compiled query becomes SQL only through governance, a build, or an inspection that returns no SQL.** No answer changes. Two edges tighten:

- `/compile` with `includeSql` in a package that serves no model yet now withholds the `sql`, with a warning coded `compile-sql-withheld`. Before, it returned SQL that no model's gates had been checked against.
- **[breaking]** A package's data files list without a `rowCount` when any model of the package carries a `#(access_filter)` or `#(authorize)` gate (or cannot say whether it does). The count is read from the raw file with no model, so no gate. The columns are still listed.

See [docs/materialization-architecture.md](https://github.com/malloydata/publisher/blob/main/docs/materialization-architecture.md#policy-over-data-rule-k-1) and [docs/upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md).
