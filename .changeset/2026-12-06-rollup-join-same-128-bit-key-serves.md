---
"@malloy-publisher/server": patch
---

A join to a rollup keyed on the same DuckDB 128-bit integer type on both sides is served from the rollup again

**[fix] On DuckDB, a join to a `#(rollup)` whose key is a `HUGEINT` on both sides, or a `UHUGEINT` on both sides, is answered from the rollup again.** Since the previous release, any join to a rollup whose key column is a 128-bit integer answered live. The build recorded only the rollup's side of the key, so it could not tell a `HUGEINT` against a `UHUGEINT` (which DuckDB compares as `DOUBLE`, a wrong answer) from two keys of one type. Now the rollup's build also describes, without running it, a probe of each join to its base keyed bigint to bigint on a field, and records the type of the querying source's key in the table's contract. A join whose two sides are the same 128-bit type reads the rollup. A mixed pair, a probe the build could not read, a querying source with no `primary_key:`, or a table built before this release still answers live (`COUNT_SEMANTICS`), with a detail naming both types when it has them. **What to do:** nothing; the next build of the rollup records the type. See [docs/preaggregation.md](docs/preaggregation.md).
