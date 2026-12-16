---
"@malloy-publisher/server": minor
---

`#@ persist storage=` on a view or a named query fails the load

`storage=` on an `#@ persist` view or named query was rewritten into an extract with a `storage-rewritten` warning, while the same key on `#(materialize)` there already failed the load. It now fails the load too, as `persist-retired-key`, like every other Publisher key on `#@ persist` there; it is never rewritten. `storage=` on a source is unchanged: still rewritten into an extract, with its warning. **What to do:** write `#(extract) into="<connection>.<table>"` in place of the `#@ persist` line, naming the managed connection over the destination's catalog and the table to copy the result into. See [docs/annotation-rules.md](https://github.com/malloydata/publisher/blob/main/docs/annotation-rules.md) and [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#rewritten-storage-declarations).
