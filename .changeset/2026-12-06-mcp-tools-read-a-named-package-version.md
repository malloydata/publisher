---
"@malloy-publisher/server": patch
---

The MCP tools `get_context` and `execute_query` read a named package version

`execute_query` takes an optional `version`, and `get_context` takes an optional `scopes[].version`. Omitted, empty or `latest`, they read the package's `latest`, as before. Named, they read that version, so two versions published side by side can each be listed and queried on purpose. Every `get_context` source card's `source_info.resource_id` now carries `version`, the version that answered; copy `resource_id` verbatim into `execute_query`. The `execute_query` result says which version answered, and so does the access record.

A version the package does not have, an archived one or a malformed one is refused with the reason REST gives: `VERSION_NOT_FOUND`, `VERSION_ARCHIVED` or `VERSION_ID_INVALID`. A `get_context` search (a target with `search_text`) reads `latest` only, because the search index is kept for `latest` alone. Naming another version there is refused with the fix, and nothing is searched; a listing of that version works. See [docs/package-versions.md](docs/package-versions.md).
