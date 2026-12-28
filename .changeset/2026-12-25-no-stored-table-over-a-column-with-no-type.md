---
"@malloy-publisher/server": minor
---

A source that reads a column whose type no database gives gets no stored table

Publisher keeps a stored table until the data's shape changes, which it learns from the column types the database gives. For some tables no database gives them: a file or a BigQuery wildcard read through another Publisher, a table name that matches several schemas, a column the login may not see in the catalog. A stored table over one was built, and kept after a column's type changed ([#3267](https://github.com/malloydata/publisher/issues/3267)).

From the next publish on 0.31.0, such a source gets no stored table (`address_unresolved`, with a `*-not-built` warning that names the table or the column) and is answered live, or 409 `load-table-unbuilt` where it says `freshness.fallback="refuse"`. An `#(extract)` that reads such a table, directly or through a stored source, is refused with the reason (`extract-upstream-refused`) and is never answered live.

**What to do:**

- **To keep a stored table or an extract,** read a table whose column types its database's catalog lists: through a connection to that database itself, by its full name with the schema, with a login that may see the columns.
- **A version published on 0.30.x** keeps its stored tables and extracts, and with them the problem above, until it is published again. A package under development, which is never published, follows the rule from its next load.
- **A BigQuery wildcard on a direct connection** keeps a stored table, under a new address from the next publish on. Plan one full build for each; until then its queries are answered live.
- **A package with an `#(extract)` into a managed database** that also stores something (`#(materialize)` or `#(rollup)`) that reads one of that database's own tables, on a server whose storage destination has another name than the managed connection, gets a new address for that stored table from the next publish on: its old one held no column types. Plan one full build for each; until then its queries are answered live.

See [docs/materialization.md](docs/materialization.md) and [docs/extracts.md](docs/extracts.md).
