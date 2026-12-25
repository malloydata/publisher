---
"@malloy-publisher/server": minor
---

`#(doc)` is the one description, a given's helper text included

A given's helper text is now its `#(doc)` note, returned as `Given.description` and shown under its
control in the Console and the report builder. Each other description spelling names the exact line
to write:

- On a given, `# description="…"`, `#(description="…")` and `#(description) …` warn as
  `description-deprecated`, and are still read when the given has no `#(doc)`. 0.31.0 refuses a
  new publish with them (a version already published keeps loading).
- A near miss of `#(doc)` (`#(docs) Revenue`, `#(doc "Revenue")`, `# (doc) Revenue`), reported as
  `annotation-near-miss`, now names the whole line to write: `#(doc) Revenue`.
- `#(markdown)` on a source, a named query or a given, which nothing reads, warns as
  `markdown-misplaced` with the `#(doc)` line to write, and 0.31.0 refuses a new publish with it
  (a version already published keeps loading). Report prose is a `##|(markdown) name` block on the model file.

`Given.description` changes for a given that has both a `#(doc)` and a `# description=`: it is now the
`#(doc)` text.

To upgrade, rewrite each as `#(doc)`: `#(description="Region to focus on")` above a `given:` becomes
`#(doc) Region to focus on`, and `# label="Region" description="Pick one"` becomes
`#(doc) Pick one` on its own line with `# label="Region"` kept. A field's `# description=` is the
renderer's tooltip tag and is unchanged. See
[docs/givens.md](docs/givens.md#annotations).
