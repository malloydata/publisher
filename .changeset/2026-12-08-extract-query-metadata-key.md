---
"@malloy-publisher/server": patch
---

`#(extract)` takes `query_metadata`

**[feature] Label an extract's origin reads on the declaration.** `#(extract) into="credible.orders" query_metadata.team="growth"` labels the reads its build makes against the origin, as `query_metadata` does on `#(materialize)`, with the same grammar and checks: each property a plain name with a string value, written dotted or as a block. It is the most specific declared layer, over the source's `#@ query_metadata`, the file's `## query_metadata` and the package's `queryMetadata`; the connection's enforced layer and the run's context still win. A value it cannot read fails the load as `extract-invalid`, where `query_metadata` failed as `extract-unknown-key` before. A rewritten `storage=` declaration now writes its `query_metadata` onto the `#(extract)` its `storage-rewritten` warning tells you to write, and a property name that is not plain is dropped there with a `storage-rewritten-key` warning. See `docs/extracts.md` and `docs/query-metadata.md`.
