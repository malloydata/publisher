---
"@malloy-publisher/server": patch
---

An extract's origin reads carry the `## query_metadata` of the file that declares it

**[fix] A model file's `## query_metadata` labels its extracts' origin reads (pre-existing).** An extract build carried the package's `queryMetadata`, never the file's, so a label every query against a file carried was missing from the warehouse reads that build its extracts. A hand-written `#(extract)` and one rewritten from a retired `storage=` declaration now carry their own file's `## query_metadata`, layered as a query against that file is: over the package's, under a rewritten declaration's own `query_metadata`, with the connection's enforced layer and the run's context still winning. A file's labels never reach another file's extracts. See `docs/query-metadata.md`.
