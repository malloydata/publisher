---
"@malloy-publisher/server": minor
---

execute_query sends only columns in _meta unless asked

MCP `execute_query` now sends `_meta.columns`, each result column's `name` and `type`, with `connection_name` and `query_timezone`, and leaves out the full Malloy `schema` and the annotations unless the call asks for them. Pass `includeMetadata: true` to keep the full schema and annotations. Those repeat per field: a `select: *` with `limit: 2` over a 70-column source was about 34 KB, and is now about 8 KB. The REST query route is unchanged. See [docs/ai-agents.md](docs/ai-agents.md#query-tool).
