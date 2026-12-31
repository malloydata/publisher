---
"@malloy-publisher/server": minor
---

`#(extract)` with `#(materialize)` or `#@ persist` on one definition fails the load

**[breaking] A definition whose own notes declare `#(extract)` together with `#(materialize)`, or with `#@ persist`, now fails the package's load with `extract-and-stored`:** `<file>:<line>: [extract-and-stored] <q> declares both #(extract) and #(materialize): an extract is a copy that replaces its origin, and #(materialize) stores a table in the source's own database, so keep one`. The two mechanisms cannot both own one definition's table. `#@ -persist` beside `#(extract)` is not a declaration and still loads.

**Who is affected:** packages that annotate one source, view or named query with both. **What to do:** keep one of the two annotations; see docs/extracts.md, "Findings".
