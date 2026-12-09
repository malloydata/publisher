---
"@malloy-publisher/server": minor
---

Every reader decides an annotation's route the way Malloy does

The server's readers that act on an annotation now decide which route a note is on through the one route registry, the same way the compiler routes it, instead of their own text patterns. Where two readers disagreed about the same text, they now agree:

- A given marked with a glued `#(secure)x` is secure everywhere: in its `secure` flag, the package's secure givens, discovery, the access record and the report manifest. Before, only the report manifest called it secure. The load now warns (`annotation-near-miss`) and asks for `#(secure)` with a space; it never refuses.
- A `#(classification)` or `#(carries)` written with another bracket pair (`#[classification]`) or as a block note (`#|(classification) … |#`) is now seen when a stored copy of the rows is checked: a served copy keeps the class on a retyped column, and a copy that cannot carry it is reported, as the `#(…)` spelling always was. **Stricter:** an `#(extract)` (or a retired `storage=`) built on a source whose class is written that way now fails the load, as it does for `#(classification)`.
- A block `#|@ … |#` note is read like a `#@` line by every reader, as the compiler reads it. **Stricter:** a block-form `#|(rollup)` or `#|@ preaggregate` inside a definition that declares `#(extract)` now fails the load (`extract-and-stored`), as the line form does.
- A source opts out of `#@ persist` when its own `@` notes delete it anywhere, as Malloy merges them: `#@ name="t" -persist` and `#|@ -persist |#` now opt out. The glued `#@-persist`, which Malloy routes nowhere, no longer does; it keeps its malformed-prefix warning.
- `compile_model` at `file` scope runs the load's materialization checks for a file whose only declaration is a bracket or block spelling (`#[rollup]`, `#|(materialize) … |#`) or an `#(extract)`.
- A stored build's copy no longer inserts its lines inside a model-level `##|(doc) … |##` block at the top of a file.
- A report's `notebook-givens-not-enabled` lint reads `##!` compiler flags as the compiler does, so a malformed `##!experimental.givens` no longer counts as enabling givens, and a block `##|! experimental.givens |##` does.
- A `#"` doc comment used for a title is routed by the compiler's own rule (no change for any valid note).
