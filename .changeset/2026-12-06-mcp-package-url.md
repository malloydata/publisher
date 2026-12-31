---
"@malloy-publisher/server": patch
---

MCP serves one package at `/mcp/environments/{environmentName}/packages/{packageName}`

A client connected to `http://localhost:4040/mcp/environments/{environmentName}/packages/{packageName}` sees only that package. On that URL, an omitted package argument means the URL's package (`get_context` and `get_skill` with no `scopes`, `execute_query` with no `packageName`), and a call that names another package is refused with `reason` `PACKAGE_OUT_OF_SCOPE`. `list_packages` and `get_status` report only that package, and answer not found for a package the server does not serve. `search_database_schema` is not offered there. A refused `execute_query` writes its access record. The URL narrows the package, not the tools, and it is not access control: `/mcp` and REST are unchanged and still see every package. See [docs/ai-agents.md](docs/ai-agents.md#one-package-the-package-url).
