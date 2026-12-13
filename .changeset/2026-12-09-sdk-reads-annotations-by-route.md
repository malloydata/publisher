---
"@malloy-publisher/sdk": patch
---

The SDK reads each annotation on the route Malloy reads it on

**[fix] The report builder, the model viewer and the given controls read an annotation by its route, as the server does.** Before, they matched text, so some notes were read on the wrong route and some were missed:

- **The report builder (`readDashboardDocument`) read a drill or a given's control from any `#` line above a declaration.** A doc note such as `#(doc) Click to drill into region` added a drill with no target. Only a tag (`# drill { … }`, `# label="…"`) is read now. A valid tag reads as before. A given's label written on an app route (`#(control) label="Since"`), which the server never read, no longer labels the builder's control either: write `# label="Since"`.
- **The model viewer's pills.** A block or bracket `#(materialize)` (`#|(materialize) … |#`, `#[materialize]`) now shows the materialized pill. A glued `#(materialize){…}`, which declares nothing, no longer shows it. `# persist`, written without the `@`, no longer shows it, and neither does `#@ persist` followed by `#@ -persist`. A doc in its block or bracket spelling is now shown as the doc, and no longer as a tag chip.
- **A given's helper text** shows its `# description=` tag. A `#(doc)` note shows its text, not `doc) …`.
- **A source's `#(filter)` notes** are read as the server reads them: keys and flags in any case (`Required` is required), and either quote. A note with an unknown key makes no filter, as on the server.

Nothing exported changes its signature.
