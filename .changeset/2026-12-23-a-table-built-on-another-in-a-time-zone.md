---
"@malloy-publisher/server": patch
---

A stored table built on another one no longer holds days cut in the wrong time zone

A `#(materialize)` source, view or named query that reads another `#(materialize)` source builds from that source's table. When a `timezone:` is set in what it reads, its table could hold a day, week or month cut in another zone than the live query's: `source: visits is zoned_base extend { … }`, stored, and read by a second stored source in UTC. Such a build now reads the original data instead of the other table, so its rows are the live query's.

**What to do:**

- **Run a materialization after the upgrade,** or let the schedule do it. These tables get a new address, so each is built once more, and so is every table built on one of them. Which tables: each `#(materialize)` source, view or named query that reads another `#(materialize)` source, where a `timezone:` other than `'UTC'` is set in either, or in anything they read. No other table is rebuilt.
- **Until that build,** a query on one of them is answered live. With `freshness.fallback="refuse"` it answers 409 `SOURCE_REFUSED` (`load-table-unbuilt`) instead, so build those first.
- **A host that names tables by address** plans the package again before it builds.
- **Expect these builds to read more.** Each step of such a chain now reads the original data, not the step before it. That holds even when every step sets the same `timezone:`.
- **An `#(extract)` whose query reads both one of these tables and the stored table it was built on** (a join of the two, say) may hold the wrong rows, and answers from them until its next build. The same materialization builds it again from the new table.
- **Copies made outside Publisher** (an export, a downstream load) from such a table may hold wrong days and need taking again.
