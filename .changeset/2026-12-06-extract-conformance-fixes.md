---
"@malloy-publisher/server": patch
---

An extract answers with live's output metadata, and loads in the forms docs/extracts.md shows

Fixes to `#(extract)`, found by the extract variant of the conformance fixture. No row an extract answers changes.

- **[fix] A copy is read back with live's outputs.** A query-shaped source, a view or a named query target answers with its outputs in live's order, each with its timeframe (`order_date.month` stays a month, where it came back a plain date) and the notes it carries as written, its source fields' included: `#(doc)`, `# label`, `# percent`, `# currency`, `#(classification)`. A view's outputs came back in the copy's column order with no notes, and a source's with none. The limits are in [docs/extracts.md](docs/extracts.md#targets-and-running-them).
- **[fix] A call of a view or named query target answers with live's drill metadata.** Each output carries the `#(malloy)` metadata live gives it (an aggregate's `calculation` marker, its drill expression, a view's naming the view), and the result carries live's drill source and filters, the target's own `where:` among them. Where any of it cannot be given, the answer is marked not drillable, so a client's drill never returns rows live would not.
- **[fix] `#(carries)` over an extract's target loads.** Its outputs' classes reach the copy, so the load no longer fails with "exposes … which has no class".
- **[fix] `#(extract)` on a `.sql()` source loads** (`source: s is duckdb.sql("…") extend { … }`), copied as `-> { select: * }`. It failed the load with `extract-invalid` ("did not bind").
- **[fix] `#(column) compare="exact"` written before a field statement** (`select:`, `group_by:` and the like) covers every field that statement names. It was read only before a field.
- **[fix] A refinement of a named query target that does not compile against its copy** (`run: q + { where: amount > 1 }`, where `q` does not output `amount`, or `run: q + { aggregate: c is count() }`) answers 400 `EXTRACT_REFINEMENT_REFUSED`, naming what it needs, rather than Malloy's compile error. A later stage's own error (`run: q + { limit: 1 } -> { … }`) stays Malloy's.
- **[fix] A DuckDB `TIMESTAMP_NS`, and an origin column that is an array, a record or an array of records, load** as the describe maps them; a build that meets a digit past the microsecond still fails `extract-precision-lost`. A `nest:` result is still refused (`extract-type-unmapped`).

**What to do:** nothing.
