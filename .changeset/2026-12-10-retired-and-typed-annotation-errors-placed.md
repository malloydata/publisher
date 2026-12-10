---
"@malloy-publisher/server": patch
---

Retired-spelling and typed query_metadata load errors give their line and the rewrite

A `#(rollup)` written with a retired spelling or an invalid key (`rollup-retired-key`, such as `namespace=`; `rollup-unknown-key`; `rollup-invalid`; `rollup-unparseable`) now fails the load with the line of the note that declares it, as `m.malloy line 4: #(rollup) on measure "total" of source "orders" has namespace="scratch", which is retired: write name="scratch.by_category" in its place …`. A `query_metadata` value on `#(materialize)` or `#(extract)` that is not a string (`query_metadata.cost_center=42`) now fails as `query-metadata-invalid` on one line, with its line and the value to write, `` write `query_metadata.cost_center="42"` ``, as it already did on `#@` and `##`. Before, both errors named only the file. A typed value that a later `-query_metadata.<name>` deletes is not reported, since nothing reads it. No error code changes.

[docs/extracts.md](docs/extracts.md#findings) is corrected: an extract whose query cannot compile against its origin (a missing table, say) fails the package's load or publish, with an error naming the extract and the table. Only an extract whose columns can still be predicted is refused alone.
