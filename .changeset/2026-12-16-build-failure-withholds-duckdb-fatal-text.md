---
"@malloy-publisher/server": patch
---

A materialization or extract build that hits a DuckDB INTERNAL or FATAL error records fixed words, not DuckDB's text

**[fix] A build source's failure reason no longer quotes DuckDB's text on an INTERNAL or FATAL error.** A load, a reload and `compile_model` already replace that text with fixed words, because it can quote a query value or a server file path. A build session keeps its DuckDB instance running past such an error, so that rewrite never ran, and the build recorded the text in the run's `manifest.failures[…].reason` (served by `GET …/materializations/{id}`, the shape of `BuildManifest.failures`), in the run's `error` (which joins every failed source's reason when nothing built) and in the package's materialization status. Those now read `INTERNAL Error: …` or `FATAL Error: …` with the fixed words; so does a run that failed as a whole on such an error, and so does an extract build's failure (`extract <target> generation <n>: INTERNAL Error: …`). Runs recorded before the upgrade keep their text. **Who is affected:** anyone who reads build failures, a control plane included. **What to do:** nothing; to see what DuckDB said, reproduce the build with DuckDB's own logging.

Fixes #2379
