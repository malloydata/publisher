---
"@malloy-publisher/server": patch
---

A retyped column is refused after the first query it breaks, and a refused column heals on its own once it is back

**[fix] Warehouse drift on a column is detected and healed as docs/inputs.md describes.** Before, a query that failed because a column the version reads changed type (DuckDB's "No function matches … sum(VARCHAR)", Postgres's SQLSTATE 42883 or 42804, BigQuery's "No matching signature", Snowflake's "Numeric value … is not recognized") did not start the version's input re-check, so the source kept failing query by query with a 400 instead of being refused with `load-type-field-mismatch`. Now it starts one, under the same once-a-minute-per-version limit and backoff as a missing column. And a source refused for a dropped or retyped column (`load-type-field-missing`, `load-type-field-mismatch`) is now re-checked on Publisher's own timer, as a missing table already was (about two minutes, backing off to every 30), so it serves again once the column is restored or typed back, with no reload. A refusal a host's binding record set is still the host's to heal: it starts no timer. **What to do:** nothing.
