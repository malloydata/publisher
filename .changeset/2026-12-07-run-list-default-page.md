---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": minor
---

The run list answers the newest 100 runs, without their manifests

**[breaking] `GET …/materializations` returns a page of the newest 100 runs when no `limit` is given, and a list row has no `manifest`.** Both the `/environments` route and the legacy `/projects` route do. Before, a package with a long run history answered every run, each with its full manifest, so the response grew with the package's history and its tables.

- With no `limit`, the response is the newest 100 runs, newest first. An explicit `limit` is honored as before, and `offset` pages as before.
- A row is a `MaterializationListItem`: a run without `manifest`. Everything else is unchanged, `metadata` included.
- The run's own read, `GET …/materializations/{materializationId}`, still returns the manifest in full.

**Who is affected:** a client that reads `manifest` from a list row, or that reads a package's whole history from the list with no `limit`.

**What to do:**

- Read a run's manifest with `GET …/materializations/{materializationId}`.
- To read more than 100 runs, send `limit` (and `offset` to page).
- The Console's run detail dialog already reads the opened run this way.
