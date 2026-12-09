---
"@malloy-publisher/server": minor
---

Every reader decides an annotation's route the way Malloy does

The server's readers that act on an annotation now decide which route a note is on through the one route registry, the same way the compiler routes it, instead of their own text patterns. Where two readers disagreed about the same text, they now agree:

- `#(secure)`, `#(classification)` and `#(carries)` are read wide, failing closed: a glued (`#(secure)x`), spaced (`#( secure )`, `# (classification)`) or cased (`#(SECURE)`, `#(Classification)`) spelling counts as the route, and the load warns (`annotation-near-miss`) with the spelling to write; the warning never refuses. For `#(secure)` the readers are the given's `secure` flag, the package's secure givens, discovery's lock, the access record, the report manifest and the search index's keyed values. For `#(classification)` and `#(carries)` they are a field's class (discovery, the classification report, the access record's classes), the `#(carries)` leak check, query governance, and the checks on a stored copy. `#(authorize)` and `#(access_filter)` keep their existing reading: a near-miss spelling of a gate already fails the load.
- A `#(classification)` or `#(carries)` written with another bracket pair (`#[classification]`) or as a block note (`#|(classification) … |#`) is now seen when a stored copy of the rows is checked: a served copy keeps the class on a retyped column, and a copy that cannot carry it is reported, as the `#(…)` spelling always was.
- A block `#|@ … |#` note is read like a `#@` line by every reader, as the compiler reads it. (See the breaking changes below.)
- `compile_model` at `file` scope runs the load's materialization checks for a file whose only declaration is a bracket or block spelling (`#[rollup]`, `#|(materialize) … |#`) or an `#(extract)`.
- A stored build's copy no longer inserts its lines inside a model-level `##|(doc) … |##` block at the top of a file.
- A report's `notebook-givens-not-enabled` lint reads `##!` compiler flags as the compiler does, so a malformed `##!experimental.givens` no longer counts as enabling givens, and a block `##|! experimental.givens |##` does.
- A `#"` doc comment used for a title is routed by the compiler's own rule (no change for any valid note).

**Breaking changes**

- A `#(carries)` or `#(classification)` in a spaced or cased spelling is now enforced: a source whose `#(carries)` list is written `#( carries )`, or that exposes a field classified `#( classification )` or `#(Classification)` off its list, now fails the load with the leak, as the exact spelling does.
- An `#(extract)` (or a retired `storage=`) built on a source whose field is classified in a bracket, block or near-miss spelling (`#[classification]`, `#|(classification) … |#`, `#( classification )`) now fails the load, as it does for `#(classification)`.
- A block-form `#|(rollup)` or `#|@ preaggregate` inside a definition that declares `#(extract)` now fails the load (`extract-and-stored`), as the line form does.
- **A source with `#@ name="t" -persist` or `#|@ -persist |#` now opts out of `#@ persist` and is served live, not from the stored table**, because Malloy deletes `persist` wherever on the `@` route it is written. The glued `#@-persist`, which Malloy routes nowhere, no longer opts out: that source is served from its stored table, and the load keeps warning that the prefix is malformed. Write `#@ -persist`.
