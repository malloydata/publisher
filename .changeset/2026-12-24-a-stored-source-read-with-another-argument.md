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
- **An argument written differently from the default** counts as another one, even when its value is the same (`concat('US', '')`, `50.0` for `50`). Write it as the default is written, or leave it out, to read the table. So does another default for a parameter of the same name, on a source built on the stored one.
- **An `#(extract)` that reads a stored source with another argument** could hold the default's rows. It is now refused alone (`extract-upstream-refused`), as is an extract built from its copy, and one that passes an argument and does not compile: the package loads with an `extract-refused` warning, no copy of it is served, and its readers answer 409 `SOURCE_REFUSED`. Write it over what the stored source is built from, with a `where:` for the rows it needs, or read the source at its default. An extract at the default keeps its copy.
- **Copies made outside Publisher** (an export, a downstream load) of such an answer or table may be wrong and need taking again.
