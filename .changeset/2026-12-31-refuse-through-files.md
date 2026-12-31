---
"@malloy-publisher/server": minor
---

`freshness.fallback="refuse"` holds also for a query through a file that does not import the source that declares it: the query gets the source's table, or 409 `SOURCE_REFUSED`, where it could run live. The package's `warnings` name each source that this reaches (`freshness-refuse-through-files`). To keep the live answer, remove `refuse` from the source.
