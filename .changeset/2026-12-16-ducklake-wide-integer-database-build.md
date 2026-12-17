---
"@malloy-publisher/server": patch
---

A database build into DuckLake stores a computed 128-bit integer exactly

**[fix] A `sum()` over a `BIGINT`, built into a DuckLake catalog, keeps every digit and serves from the copy.** DuckDB computes such a sum as a 128-bit integer, which DuckLake writes to Parquet as a `DOUBLE`: a database-tier build stored it so, losing every digit past 2^53, and the served copy left the column out, answering it live. The build now stores each such column as `DECIMAL(38,0)`, as an extract build already did, so the contract and `nativeSchema` agree (`DECIMAL(38,0)`, `gateExact: true`) and the copy answers the column as live does. A value past 38 digits is built with the computed type, as before; the build never fails for it. A plain DuckDB target and other dialects are unchanged. **Who is affected:** `#(materialize)` sources built in a DuckLake catalog by the database tier. **What to do:** nothing; the table's next build stores it so. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md).
