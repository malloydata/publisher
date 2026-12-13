---
"@malloy-publisher/server": patch
---

An extract's origin reads carry the `## query_metadata` of the file that declares it, and the `#@ query_metadata` of the source it reads

**[fix] A model file's `## query_metadata`, and a source's `#@ query_metadata`, label its extracts' origin reads (pre-existing).** An extract build carried the package's `queryMetadata` and nothing more specific, so labels that every query against a file or source carried were missing from the warehouse reads that build its extracts. A hand-written `#(extract)` and one rewritten from a retired `storage=` declaration now carry their own file's `## query_metadata` and their source's `#@ query_metadata`, layered as a query against that source is: package, then file, then source, then a rewritten declaration's own `query_metadata`, with the connection's enforced layer and the run's context still winning. One file's or source's labels never reach another's extracts. `docs/query-metadata.md` now says which origins carry the labels: a Postgres origin's passthrough read carries none. See `docs/query-metadata.md`.
