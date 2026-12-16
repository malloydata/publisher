---
"@malloy-publisher/server": patch
"@malloy-publisher/skills": patch
---

The materialization skill and the API spec now match what the server does

- **The `malloy-materialization` skill** teaches the closed incremental range (the previous mark,
  less `lookback=`, through the source's newest watermark), says a NULL `merge_key=` fails the build,
  says a table past its freshness window still serves marked stale and is answered live only past
  its bound, and no longer says #2388 fixed the `INHERITED_FILTER_UNVERIFIED` 403.
- **`api-doc.yaml`** lists the 409 `VERSION_NOT_LATEST` and 503 `BUILD_PLAN_REFRESHING` that
  `POST …/materializations` answers, says a run started after an archive answers 410, marks
  `upstream_altered` as no longer produced, and says when a source is refused `upstream_unread`.
- **`api-doc.v1.yaml`**: the `x-publisher-bypass-authorize` header skips gates on `:query` only;
  `:compile` and MCP ignore it.

No behaviour changes.
