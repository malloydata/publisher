---
"@malloy-publisher/server": patch
---

A database build into DuckLake stores a computed 128-bit integer exactly

**[fix] A `sum()` over a `BIGINT`, built into a DuckLake catalog, keeps every digit and serves from the copy.** DuckDB computes such a sum as a 128-bit integer, which DuckLake writes to Parquet as a `DOUBLE`: a database-tier build stored it so, losing every digit past 2^53, and the served copy left the column out, answering it live. The build now stores each such column as `DECIMAL(38,0)`, as an extract build already did, so the contract and `nativeSchema` agree (`DECIMAL(38,0)`, `gateExact: true`) and the copy answers the column as live does. A value past 38 digits is built with the computed type, as before; the build never fails for it, and another conversion error fails it as it always did, without a second build. A plain DuckDB target and other dialects are unchanged. **Who is affected:** `#(materialize)` sources built in a DuckLake catalog by the database tier. **What to do:** nothing for a source rebuilt in full; its next build stores it so. An incremental source built before this fix stays lossy until a full rebuild: a delta merges into the column's existing type. Rebuild such a source in full. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md).

## Upgrading

### Operators

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| A stored table built in a DuckLake catalog by the database tier (a `#(materialize)` source on a DuckDB or DuckLake connection whose table is in a DuckLake catalog) with a column DuckDB computes as a 128-bit integer, such as a `sum()` over a `BIGINT` | Stored as `HUGEINT`, which DuckLake writes to Parquet as a `DOUBLE`: every digit past 2^53 lost, the contract read it `gateExact: false`, and the served copy left the column out, so a query reading it was answered live | Stored as `DECIMAL(38,0)`, every digit kept, as an extract build already stored it: the contract and `nativeSchema` read `DECIMAL(38,0)`, `gateExact: true`, and the served copy answers the column as live does. A value past 38 digits is built with the computed type, as before. A plain DuckDB target and other dialects are unchanged | Nothing for a source rebuilt in full: its next build stores it so. An incremental source built before 0.27.0 stays lossy until a full rebuild, because a delta merges into the column's existing type: rebuild it in full |
