---
section: authors
breaking: yes
situation: A `#(materialize)` source or an `#(extract)` that reads a column whose type no database gives, such as one of a file or a BigQuery wildcard read through another Publisher, of a table name that matches several schemas, or a column the login may not see in the catalog
before: the table is built, and kept after a column's type changes ([#3267](https://github.com/malloydata/publisher/issues/3267))
after: from the next publish on, the source gets no stored table (`address_unresolved`) and is answered live, or 409 `load-table-unbuilt` with `freshness.fallback="refuse"`; an extract that reads such a table, directly or through a stored source, is refused with the reason (`extract-upstream-refused`) and never answered live. A version published on 0.30.x keeps its stored tables and extracts until it is published again; a package that is never published follows the rule from its next load
action: read a table whose column types its database's catalog lists: through a connection to that database itself, by its full name with the schema, with a login that may see the columns. A BigQuery wildcard on a direct connection keeps a stored table under a new address, so plan one full build for each after you publish
check: Run 0.31.0's `--check --config <file>` and look for `*-not-built` and `extract-refused` warnings that say a type is missing.
---
