---
section: authors
breaking: no
situation: A `#(materialize)` source, view or named query, or a `#(rollup)`, that reads a source which is itself stored, where an `#(extract)` is declared in the file of either one
before: a run leaves the table out and reports success. Only the server's log says so, and queries are answered from the stored source's table. A source that joins the stored one is built from the original tables
after: the next run builds the table, from the stored source's table, and queries read it. A source that joins the stored one is built from its table
action: expect the new tables, and their storage, after the next run. Remove the annotation from one that you do not want
---
