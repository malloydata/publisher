---
"@malloy-publisher/server": patch
---

A stored source with a parameter answers other arguments with their own rows

A `#(materialize)` source whose parameter has a default (`source: sales(region::string is 'US') is …`) stores the rows of that default. A query that passed another argument (`sales(region is 'EU')`), itself, through an extension or in a join, was answered from that table, so with the default's rows or none. It is now answered live, and the path report says why. A query at the default still reads the table.

A stored source, view or named query that reads `sales(region is 'EU')` was built from the same table, so its own table held wrong rows. It is now built from the original data. A `#(rollup)` on a source that reads one this way is no longer built (`upstream_table_unusable`); its measures are answered from the source's own table, when it has one, or live.

**What to do:**

- **Run a materialization after the upgrade,** or let the schedule do it. These tables get a new address, so each is built once more, and so is every table built on one of them. Which tables: each `#(materialize)` source, view or named query that reads another `#(materialize)` source with an argument other than its default, itself or through other sources. No other table is rebuilt.
- **Until that build,** a query on one of them is answered live. With `freshness.fallback="refuse"` it answers 409 `SOURCE_REFUSED` (`load-table-unbuilt`) instead, so build those first.
- **A host that names tables by address** plans the package again before it builds.
- **An argument written differently from the default** counts as another one, even when its value is the same (`concat('US', '')`, `50.0` for `50`). Write it as the default is written, or leave it out, to read the table.
- **An `#(extract)` that reads a stored source with another argument** may hold wrong rows, and answers from them until its next build. That build now fails, because an extract never reads the origin past a stored table. Store the rows it needs in a source of their own (`#(materialize) source: eu is sales(region is 'EU') -> { select: * }`) and write the extract over that. An extract that reads one of the rebuilt tables is right after its next build.
- **Copies made outside Publisher** (an export, a downstream load) of such an answer or table may be wrong and need taking again.
