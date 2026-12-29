---
"@malloy-publisher/skills": patch
---

The small loop's speed runs can keep tables in managed storage, and a person chooses the place

- `[speed]` in `loop.toml` takes `store`, `"warehouse"` or `"managed"`. There is no default: without it no `improve_latency` run starts, and `next` says what differs between the two. A `measure_latency` run still times the queries, proposes no table, and ends with the same choice. `store_in` names the dataset, or the managed connection, and replaces `dataset`. `fresh_for` says how old a copy in managed storage may get. `store_is_set` replaces `dataset_is_set`.
- With `store = "managed"`, `next` offers the result of each view and named query the timed queries call, and a copy of a source that is written as a query. It prints the one `#(extract)` line to write, `submit` accepts that line only, and the second run times the old version against the new one as it does for a warehouse table.
- A predicted time in managed storage is what a small copy took when it was measured, and `next` says where it was measured. What one line cannot keep is named after the list with its reason.
- The result of a view or a named query is offered for managed storage only when no timed query is known to fail under its copy. Only a plain call of it, on a file that holds the whole of the file declaring it, counts as answered. A query known to be refused, such as one on a file that imports only some names, leaves the view out and is named with the change that would mend it. Any other query that names it is listed as one that cannot be told. A query the server refuses for the copy after the publish is a reason to go back.
- One speed run can add several tables with one publish. `next` recommends a set of tables, with what the set is predicted to do as a whole, and a person takes the set, some of its numbers, or none: `"pick": [1, 3]`, and `[]` for none. The second run times every query once and says keep or go back for each table, from the queries that table answered. A query that looks slower is timed again before it counts, and one that no picked table answered drops no table: the tables wait for a person.
