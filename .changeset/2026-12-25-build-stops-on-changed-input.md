---
"@malloy-publisher/server": patch
---

A run no longer builds over an input that broke its contract, and keeps the table built before

**[breaking] A run of a published version checks the version's inputs before it builds, and a build that reads one that no longer holds what the version was published with fails instead of replacing its table.** That is a table or column gone, or a column of another type. The input is refused for the whole source, not for a column, as a query over it is: a build that only joins the changed table, or never uses the changed column, built on 0.30.0 and now fails too. The build fails with `code: source_refused` and `retryable: false`, as 0.30.0 did only when DuckDB 2.0 itself changed the type. The run's other tables build. The table built before stays in the manifest of a standalone run and goes on answering, as old as it is; before, a run that failed a table and built another left the failed one with none. An input that only gained columns or widened, or that could not be read, stops nothing.

**Who is affected:** runs over tables whose columns changed since the version was published, whether or not a build uses those columns. **What to do:** repair the table, or publish a new version; the next run builds again. `refuseOnDrift: false` builds over changed inputs, as before.
