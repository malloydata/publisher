---
section: authors
breaking: yes
situation: A `#(materialize)` source that joins a table to a `.sql()` source, or holds a SQL expression (`sql_number()` and the like), where no other stored source reads that table without either
before: its stored table keeps its address when the package is published again without a change to the source
after: from the next publish on, its stored table has a new address, so it is built once in full. Until then its queries are answered live, or 409 `load-table-unbuilt` with `freshness.fallback="refuse"`. A version that is not published again keeps its table; a package that is never published gets the new address at its first load
action: run the materialization right after the publish
---
