---
section: authors
breaking: yes
situation: A package that has an `#(extract)` into a managed database and also stores something (`#(materialize)` or `#(rollup)`) that reads one of that database's own tables, on a server whose storage destination has another name than the managed connection
before: the stored table keeps its address, and is kept, after the type of a column it reads changes ([#3267](https://github.com/malloydata/publisher/issues/3267))
after: from the next publish on, the address holds the column types, so the stored table has a new address and is built once in full. Until then its queries are answered live, or 409 `load-table-unbuilt` with `freshness.fallback="refuse"`. After a later change of a type, the next publish gives it a new address again, and an incremental refresh builds it in full. A version published on 0.30.x keeps its table until it is published again; a package that is never published gets the new address at its first load. Where the two names are equal nothing changes, and no extract is built again for this
action: run the materialization right after the publish
---
