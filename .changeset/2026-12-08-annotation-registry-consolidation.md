---
"@malloy-publisher/server": minor
---

`##(text)` is retired, and more annotations are read through the route registry, with warnings

**[breaking] `##(text)` and `#(text)`, the older spelling of `##(markdown)`, fail the load as `text-retired`, wherever they are written.** Line and block notes both (`##(text) …`, `##|(text) name … |##`). The finding carries the exact rewrite: the same note spelled `##(markdown)`. **What to do:** replace `(text)` with `(markdown)` in each such note. Nothing else about the prose changes.

**[new] Deprecation warnings, each still read.** None of these fails a load that loads today; each can be moved to failing later with a one-line change to its route:

- **`#(agent-hidden)` and `##(agent-hidden)` warn `deprecated-agent-hidden`.** The mark still hides a source from agent retrieval and the agent catalog, and the source stays queryable by name. Leaving the source out of the package's `index.malloy` `export { … }` replaces it only where answering 404 by name is acceptable: a curated-out source is not queryable by name, and on a curated package a source a notebook declares answers 404 too. Where the source must stay queryable by name, keep the mark for now. A mark on a field, where nothing reads it, warns `agent-hidden-invalid`.
- **`##(filters)` warns `deprecated-filters`.** It configured a notebook's filter bar, which Publisher no longer has. **What to do:** convert the notebook to a report, with a `given:` for each filter ([docs/givens.md](docs/givens.md), [docs/reports.md](docs/reports.md)).

**[changed] `#(filter)` is in the route registry, and its findings are recoded.** Every note is read exactly as before, by the same tokenizer: the same `filterParams`, `required` and `implicit` semantics, keys and flags in any case, `bypassFilters`, and the `deprecated-filter-annotation` warning. The registry decides only where a note may sit and how its findings are coded, all warnings: a parameter or flag the reader does not know is `filter-unknown-key`; a missing or bad value, or a note anywhere but above a `source:` statement, `filter-invalid`; and a note read as written that is not tag properties (`dimension=a.b`) `filter-unparseable`, as spelling advice. A field's JSON `#(filter) {"type": …}` is named as the notebook filter-bar setting it is, with the rewrite to a report. A malformed `required` or `implicit` note still makes its source refuse every query, and an error-severity `filter-invalid` says so; the package still loads. `filter-annotation-invalid` and `filter-annotation-not-read` are no longer produced. **What to do:** watch `Package.warnings` for the new codes.

**[new] Unknown keys on the tags Publisher owns on the `#` route warn.** A given's `#` tag reads `label`, `description`, `control`, `range_min`, `range_max` and `suggest` (`query`, `source`, `dimension`); any other key warns `given-control-unknown-key`. `# drill` reads `to` and `given` (`drill-unknown-key`), and the model's `## dashboard` reads `columns` (`dashboard-unknown-key`). Malloy's own render tags are not checked. [docs/annotation-reference.md](docs/annotation-reference.md) lists each owned tag, where it attaches and its keys.
