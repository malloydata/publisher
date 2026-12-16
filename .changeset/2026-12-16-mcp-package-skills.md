---
"@malloy-publisher/server": patch
---

MCP package skills extension and SDK v2 server runtime

Package URLs (`/mcp/environments/:env/packages/:pkg`) now advertise default package skills through the [MCP Skills extension](https://skills.extensions.modelcontextprotocol.io/specification/beta/skills) (`skills/list`, `skills/get`, and `resources/read`) alongside the existing `get_skill` tool.

Both `/mcp` and package URLs are now served through `@modelcontextprotocol/server` and `@modelcontextprotocol/node` (SDK v2), adding support for the `2026-07-28` MCP protocol version alongside `2025-11-25` clients. `tools/list` responses no longer include `execution.taskSupport` (omission has the same meaning as `"forbidden"`). See [docs/ai-agents.md](docs/ai-agents.md).
