---
"@malloy-publisher/server": minor
---

A retyped column is refused after the first query it breaks, and a refused column heals on its own once it is back

**[breaking] A query on a column whose type changed in the warehouse now leads to `409 SOURCE_REFUSED` with `load-type-field-mismatch`, not a 400 on every query.** Before, a query that failed because a column the version reads changed type (DuckDB's "No function matches … sum(VARCHAR)", Postgres's SQLSTATE 42883 or 42804, BigQuery's "No matching signature", Snowflake's "Numeric value … is not recognized") did not start the version's input re-check, so the same request answered 400 query by query. Now it starts one, under the same once-a-minute-per-version limit as a missing column, and the next request answers the 409 a load or route re-check already gave. A query-started re-check that refuses nothing it did not already refuse backs that limit off, doubling to every 30 minutes, so a query's own type mistake on a version that holds another refusal no longer re-checks it every minute.

**[breaking] A source refused for a dropped or retyped column (`load-type-field-missing`, `load-type-field-mismatch`) is re-checked on Publisher's own timer,** as a missing table already was: about two minutes after the refusal, backing off to every 30. So it serves again once the column is restored or typed back, with no reload. Each timed re-check reloads the version and reads its inputs' catalog, which on Snowflake can resume a suspended warehouse and on BigQuery is billed. A refusal a host's binding record set is still the host's to heal: it starts no timer.

**What to do.** A client that handled a retyped column's 400 should handle the `409 SOURCE_REFUSED` with `load-type-field-mismatch` that a load already answered. An operator who watches warehouse cost should expect the timed re-checks while a column refusal stands. Restoring the column, or republishing the version to adopt it, stops them. See [docs/upgrading-to-0.27.md](../docs/upgrading-to-0.27.md) and [docs/inputs.md](../docs/inputs.md#4-the-binding-check).
