---
"@malloy-publisher/server": patch
---

MCP serves one package at `/mcp/package/{environment}/{package}`

A client connected to `http://localhost:4040/mcp/package/{environment}/{package}` sees only that package. This is the same path a hosted deployment serves. `get_context` with no `scopes` answers for that package, and `list_packages` and `get_status` report only it. A call that names another package, in `environmentName` and `packageName` or in `scopes`, is refused with an error that names both packages. `search_database_schema` is not offered there. The URL keeps an agent in one package; it is not access control, since `/mcp` is unchanged and still sees every package. See [docs/ai-agents.md](docs/ai-agents.md#one-package-the-package-url).
