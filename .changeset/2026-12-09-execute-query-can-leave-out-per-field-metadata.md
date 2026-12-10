---
"@malloy-publisher/server": patch
---

execute_query leaves out per-field metadata unless asked

MCP `execute_query` now sends `_meta.columns`, each result column's `name` and `type`, with `connection_name` and `query_timezone`, and leaves out the full Malloy `schema` and the annotations. Those repeat per field: a `select: *` with `limit: 2` over a 70-column source was about 34 KB, and is now about 8 KB. Set `includeMetadata: true` to get them back. The REST query route is unchanged. See [docs/ai-agents.md](docs/ai-agents.md#query-tool).
