---
"@malloy-publisher/server": patch
---

An extract that reads both another extract and a stored table is refused at plan time

An extract whose query reads both another extract of its package and a stored table (a `#(materialize)` or `#@ persist` source, a rollup's base, a persisted view or query) is now refused alone when the package plans, `extract-upstream-refused`, with a message naming both. Before, it was planned, and every build of it failed with a message about reading "a table of the managed database besides the package's own extracts". A build reads either the package's own extracts or its stored tables, never both: read the stored table through an extract of its own. The package keeps loading, and the extract's readers answer 409 `SOURCE_REFUSED`. An extract's `dataAsOf` is also now the oldest of every input it reads, of either kind. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#targets-and-running-them).
