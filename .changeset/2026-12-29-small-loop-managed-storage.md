---
"@malloy-publisher/skills": patch
---

The small loop's speed runs can keep tables in managed storage, and a person chooses the place

- `[speed]` in `loop.toml` takes `store`, `"warehouse"` or `"managed"`. There is no default: without it no speed run starts, and `next` says what differs between the two. `store_in` names the dataset, or the managed connection, and replaces `dataset`. `fresh_for` says how old a copy in managed storage may get. `store_is_set` replaces `dataset_is_set`.
- With `store = "managed"`, `next` offers the result of each view and named query the timed queries call, and a copy of a source that is written as a query. It prints the one `#(extract)` line to write, `submit` accepts that line only, and the second run times the old version against the new one as it does for a warehouse table.
- A predicted time in managed storage is what a small copy took when it was measured, and `next` says where it was measured. What one line cannot keep is named after the list with its reason.
- A view is offered for managed storage only when none of the timed queries would fail under its copy. A query that calls it through an extending source, nests it, or runs on a file that imports only some names is named with the change that would mend it. A query the server refuses for the copy after the publish is a reason to go back.
