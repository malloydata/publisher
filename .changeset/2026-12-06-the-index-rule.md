---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": minor
---

Only `#(index)` is read, with its own keys; every other index spelling fails the load

**[breaking] The dimension index reads one spelling, `#(index)`, on a line of its own, with the keys `refresh=`, `freshness.window=` and `freshness.fallback=`.** Each of these now fails the publish and the load, and the error names the file, the line, the text it read and the fix:

- `#(index_values)`, in any form, including `#(index_values) n=200` (`index-invalid`): write `#(index)`.
- `#(index)` spelled another way: `#( index )`, `#(index n=5)`, `#(index)n=1`, `# (index)`, `#[index]` or a block note (`index-invalid`): write `#(index)`.
- Another note on the same line, `#(index) #(doc) "…"` (`index-invalid`): the tag parser reads the rest of the line as a comment, so the doc was never read. Move `#(doc)` to its own line.
- A bare word or a value list, `#(index) primary_key` or `#(index) ["a", "b"]` (`index-invalid`). For `primary_key` or `primary`: remove it; a primary key is declared with `primary_key:` on the source.
- A payload that does not parse (`index-unparseable`).
- A key outside the three, such as `n=` (`index-unknown-key`), and `sharing=` or `schedule=` (`index-retired-key`).

**[breaking] `#(index)` on a measure, a view or a join, public or not, fails the load as `index-invalid`.** Before, it was the `entities-not-a-dimension` warning. `#(index)` attaches to dimensions only.

**[breaking] The package warnings `entities-not-a-dimension`, `entities-sharing-not-allowed-on-dimension` and `entities-schedule-not-allowed-on-dimension` are removed,** with their `publisher_package_entities_findings_total` reasons (`not_a_dimension`, `sharing_not_allowed_on_dimension`, `schedule_not_allowed_on_dimension`): what they warned about now fails the load as above. A client that matched on them should match on `index-invalid` and `index-retired-key`.

The Console's model viewer offers sample values only for a dimension tagged `#(index)` exactly, as the server reads it.

**Who is affected:** a package that tags a dimension with `#(index_values)`, with a spaced or glued `#(index)`, with a bare word or a key other than the three, with `#(doc)` after `#(index)` on one line, or tags a measure, view or join with `#(index)`. **What to do:** apply the fix the error names. The seeded samples come from credibledata/malloy-samples, which converts them in its PR #26. See [annotation-reference.md](../docs/annotation-reference.md) and [packages.md](../docs/packages.md#annotations-that-do-nothing).
