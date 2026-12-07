---
"@malloy-publisher/server": patch
---

A simulated BigQuery table now predicts its string collations, so it serves string filters

**[fix] Under simulated materialization, a BigQuery table is predicted to serve a query that compares a string, as a real build of it would.** Before, simulation did not read a BigQuery build's string collations. It recorded every string column as unknown, so a query such as `where: corpus = 'hamlet'` was predicted to answer live, while a real build of the same table served it. Simulation now dry-runs the build SQL and records each string column's collation from the result schema: `binary`, or `bigquery:<collation>` such as `bigquery:und:ci`, the same values a real build records. A column the dry run cannot settle stays unknown and answers live, and so does a plain string when the destination dataset sets a default collation, since a build's column would take it. The dry run itself bills no bytes, but reading each referenced dataset's `INFORMATION_SCHEMA` is billed (BigQuery's 10 MB minimum for each catalog view read), once per dataset per simulation. A source on a `publisher` proxy is not dry-run, so its strings stay unknown. **What to do:** nothing. See [docs/materialization.md](docs/materialization.md#simulated-materialization).
