---
section: authors
breaking: no
situation: (0.32.8) A `#(materialize)` source, view or query, or a `#(rollup)`, that is built from another stored source's table, leaves out or renames one of that source's names and declares it again (`except: a`, then `dimension: a is ...`), and reads a stored field that reads that name
before: it is built over the other source's table, and holds that field as it was before the name was declared again, so it can hold an old value, or rows that a filter on that field leaves out
after: it is not built, with the warning `upstream_table_unusable`, which names the field, and is answered live from the first start, also where it says `freshness.fallback="refuse"`, and not with a 409. So is each stored table that reads it. An extract that reads it is built from its origin. Every other stored table stays and is not built again
action: nothing is required for right answers from stored tables. Expect these queries to take as long as they would without the table, and the load of them on the warehouse. To have the table built again, declare the field that the warning names again too, in the same extension, or give the new definition a name of its own. An extract that reads such a source is not right until it is built again, and its old copy is served until then: a standalone server builds it at its next run, and a host has to instruct a new generation. Check values that you took from such a table or extract before
check: After the upgrade, look for `upstream_table_unusable` with "declared again" in what `--check` prints or in the server's log, and for the extracts that read a source it names.
---
