---
"@malloy-publisher/server": patch
---

A data app opened at a published version keeps querying it after a failed lookup

**[fix] A transient error no longer sends a pinned data app to `latest`.** A page opened at `…/index.html?versionId=1.2.0` reads the package once to confirm the version, and remembered a failed read for the life of the page: one `503` (the memory governor, say) or a network error sent every later query to the package's `latest` version, silently. Now only an answer is remembered. A `400` or `404` (not a version of this package, as when a proxy forwards a `versionId` of its own) still queries `latest`; another `4xx` does too, as before, with a console warning. A `5xx`, `408`, `429` or network error is retried twice; if the read still fails, the query rejects with an error naming the version instead of answering from `latest`, and the next query asks again. **Who is affected:** data apps served with package versioning on. **What to do:** nothing; an app that catches `Publisher.query` errors sees this one too. See [docs/html-data-apps.md](docs/html-data-apps.md).

Fixes #1413
