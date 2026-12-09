---
"@malloy-publisher/server": minor
---

`##(text)` is retired, and more annotations are read through the route registry, with warnings

**[breaking] `##(text)` and `#(text)`, the older spelling of `##(markdown)`, fail the load as `text-retired`.** Line and block notes both (`##(text) …`, `##|(text) name … |##`). The finding carries the exact rewrite: the same note spelled `##(markdown)`. **What to do:** replace `(text)` with `(markdown)` in each such note. Nothing else about the prose changes.

**[new] Deprecation warnings, each still read.** None of these fails a load that loads today; each can be moved to failing later with a one-line change to its route:

- **`#(agent-hidden)` and `##(agent-hidden)` warn `deprecated-agent-hidden`.** The mark still hides a source from agent retrieval and the agent catalog, and the source stays queryable by name. Leaving the source out of the package's `index.malloy` `export { … }` replaces it only where answering 404 by name is acceptable: a curated-out source is not queryable by name, and on a curated package a source a notebook declares answers 404 too. Where the source must stay queryable by name, keep the mark for now. A mark on a field, where nothing reads it, warns `agent-hidden-invalid`.
- **`##(filters)` warns `deprecated-filters`.** It configured a notebook's filter bar, which Publisher no longer has. **What to do:** convert the notebook to a report, with a `given:` for each filter ([docs/givens.md](docs/givens.md), [docs/reports.md](docs/reports.md)).

**[changed] `#(filter)` is read through the route registry.** A valid note is read exactly as before: the same `filterParams`, `required` and `implicit` semantics, `bypassFilters`, and the `deprecated-filter-annotation` warning. `implicit` and `required` are bare flags, as before. The note is now parsed as MOTLY tag properties and its keys are matched as written, so `Dimension=` is an unknown key where it used to be read as `dimension=`. The codes change, all warnings: a note that does not parse is `filter-unparseable`, a key it does not read `filter-unknown-key`, and a missing or bad value, a flag given a value, or a note anywhere but above a `source:` statement `filter-invalid`. A field's JSON `#(filter) {"type": …}` is named as the notebook filter-bar setting it is, with the rewrite to a report. A malformed `required` or `implicit` note still makes its source refuse every query, and an error-severity `filter-invalid` says so; the package still loads. `filter-annotation-invalid` and `filter-annotation-not-read` are no longer produced. **What to do:** watch `Package.warnings` for the new codes.

**[new] Unknown keys on the tags Publisher owns on the `#` route warn.** A given's `#` tag reads `label`, `description`, `control`, `range_min`, `range_max` and `suggest` (`query`, `source`, `dimension`); any other key warns `given-control-unknown-key`. `# drill` reads `to` and `given` (`drill-unknown-key`), and the model's `## dashboard` reads `columns` (`dashboard-unknown-key`). Malloy's own render tags are not checked. [docs/annotation-reference.md](docs/annotation-reference.md) lists each owned tag, where it attaches and its keys.
