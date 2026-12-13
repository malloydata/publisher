---
"@malloy-publisher/server": patch
---

Retired-spelling and typed query_metadata load errors give their line and the rewrite

- **`#(rollup)`.** A `#(rollup)` that fails the load with `rollup-retired-key` (such as `namespace=`), `rollup-unknown-key`, `rollup-invalid` or `rollup-unparseable` now names the line of the note that declares it, as `m.malloy line 4: #(rollup) on measure "total" of source "orders" has namespace="scratch", which is retired: write name="scratch.by_category" in its place …`. Before, it named only the file.
- **`#(materialize)`.** A `query_metadata` value that is not a string on a `#(materialize)` source, view or named query (`query_metadata.cost_center=42`) now fails the load on one line, at its line, with the value to write: ``m.malloy line 3: `query_metadata.cost_center` must be a plain name with a string value; write `query_metadata.cost_center="42"`. [query-metadata-invalid]``. Before, the line named only the file and gave no rewrite. This matches `#@` and `##`.
- **`#(extract)`.** The same value on a hand-written `#(extract)` now fails, under "The package's #(extract) declarations cannot be bound:", at the note's line rather than the query's, with the same rewrite: ``m.malloy:2: [query-metadata-invalid] #(extract) on q: … must be a plain name with a string value; write `query_metadata.cost_center="42"` ``. A property name that is not plain gets the rename to make instead.
- Only the value in effect is judged, as MOTLY merges the object's notes on that route and its reader reads them: last write wins, in the dotted, spaced and block forms alike; `-query_metadata.<name>` deletes it, and a deletion stands even if the name is written again after it. A value nothing reads is not reported. A value in effect is reported once, at the note that last writes it, with the value to write.
- No error code changes.

[docs/extracts.md](docs/extracts.md#findings) is corrected. An extract whose query cannot compile against its origin (a missing table, say) fails the package's load or publish, with an error naming the extract and the table. Only an extract whose columns can still be predicted is refused alone.
