---
"@malloy-publisher/server": minor
---

An extract over a stored source is built from the stored table, never the origin

**[feature] An extract whose query reads a `#(materialize)` or `#@ persist` source, a `#(rollup)` base, a `#@ persist` named query, or a `#@ persist` view it calls is now built over that stored table.** Its build routes the extract's own query through the serve router, pinned to the run's stored tables, and builds from the answering leg's SQL. Before, such an extract read the origin's raw rows, so its copy could differ from the table every other reader saw.

- The build plan makes the extract's node depend on each stored table it reads, a level after them.
- `extract.upstreams` on its manifest entry is now a union by `kind`: `{kind: "extract", target, generation}` for a chained extract (the existing entries, now with `kind`), and `{kind: "stored", sourceEntityId, physicalTableName, builtAt}` for a stored table. The extract's `dataAsOf` is the oldest of its upstreams': for a stored table, the start of the run that built it.
- An extract whose stored upstream the build plan refused is refused alone, with the new finding code `extract-upstream-refused`: its readers answer 409 `EXTRACT_REFUSED` naming the upstream, and the package still loads.
- A persisted view is read wherever the extract's compiled query reaches it. Its table answers only a call of the view on its declaring source at the head of the query; any other read (a nest, a join, an extension, a query-shaped source over it, another view built on it, a call through an extension or an import alias, a refined call) refuses the extract at plan time with `extract-upstream-refused`. A refined call of a persisted query (`pq + { limit: 10 }`) is refused the same way.
- A build fails, the previous generation serving, when no stored table answers the query (a regroup finer than a rollup's grain), when the run holds no table for an upstream, or when a table's age is unknown.

**Who is affected:** packages with an extract over a stored source, and hosts that read `extract.upstreams`. **What to do:** a host reads `kind` on each `extract.upstreams` entry, sends a stored upstream's entry (with its `dataAsOf`) in the `referenceManifest` of a run that builds such an extract, and builds in graph order. See docs/extracts.md, "An extract over a stored source".
