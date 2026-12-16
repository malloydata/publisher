---
"@malloy-publisher/server": minor
---

`#(column)` reads only `compare="exact"`, on every field, and fails the load on anything else

This belongs to the release after the extracts release, alongside the index rule, not to the extracts release.

**[breaking] A `#(column)` note on any field now fails the load when it sets a key other than `compare=` (`column-unknown-key`, `type=` included, which nothing reads yet), a `compare=` other than `"exact"` (`column-invalid`, which replaces `extract-compare-invalid`), or does not parse (`column-unparseable`).** That covers dimensions, measures, and query and view output fields, in every model file and notebook. A note that did not parse used to be read as no declaration, and an unknown key or a note off an extract's output was ignored. A valid `compare="exact"` on a field that is not an extract's output still loads and does nothing. A stray or misspelled `#(column)` on any field, such as `#(colum)`, `#(Column)` or `# (column)`, fails the load with `materialization-near-miss`; the renderer's `# column { … }` tag is a different route and is untouched.

**[breaking] `#(extract)`, `#(materialize)`, `#(rollup)` or `#(column)` with its payload glued on (`#(extract)into="credible.orders"`) now fails the load with `materialization-near-miss`, whose fix is a space after the route.** Malloy routes such a note nowhere, so it declared nothing: a glued `#(extract)` left its query served live, with no finding or warning.

**[breaking] An `#(extract)` note whose payload does not parse now fails with `extract-unparseable`, on the note's own line, and its other keys are not checked.** `extract-invalid` stays for a payload that parses but is invalid.

Each is a line in the package's load error naming the file, the line, the note, the key or value, and the fix. The API's `ExtractFindingCode` is unchanged.

**Who is affected:** a package with such a note, and anything that matched `extract-compare-invalid` or `extract-invalid` for an unparseable note. **What to do:** fix the line the load error names, and match the new codes. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#declaring-how-a-column-compares).
