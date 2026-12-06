---
"@malloy-publisher/server": minor
---

`#(column)` on an extract's output reads only `compare=`, and fails the load on anything else

**[breaking] A `#(column)` note on an extract query's output now fails the load when it sets a key other than `compare=` (`column-unknown-key`, `type=` included, which nothing reads yet), a `compare=` other than `"exact"` (`column-invalid`, which replaces `extract-compare-invalid`), or does not parse (`column-unparseable`).** A note that did not parse used to be read as no declaration, and an unknown key was ignored. A misspelled route on an extract's output, such as `#(colum)` or `#(Column)`, fails the load with `materialization-near-miss`; the renderer's `# column { … }` tag is a different route and is untouched.

**[breaking] An `#(extract)` note whose payload does not parse now fails with `extract-unparseable`, on the note's own line, and its other keys are not checked.** `extract-invalid` stays for a payload that parses but is invalid.

Each is a `<file>:<line>: [<code>] <message>` line in the package's load error, naming the route, the key or value, and the fix. The API's `ExtractFindingCode` is unchanged.

**Who is affected:** a package with such a note, and anything that matched `extract-compare-invalid` or `extract-invalid` for an unparseable note. **What to do:** fix the line the load error names, and match the new codes. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#declaring-how-a-column-compares).
