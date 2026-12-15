---
id: mcp
paths:
  - "packages/server/src/mcp/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

MCP tools are a public API: a removed or renamed tool or argument, or a changed default, is
breaking. `get_context`'s response shape matches a hosted Malloy retrieval API (docs/ai-agents.md):
flag any change but an added optional field. A deprecated tool or argument keeps working, names its
replacement in its description, and is counted with `recordDeprecatedUsage`.

A tool that runs caller SQL, returns table statistics or writes a package or connection is an
operator action (docs/security-posture.md), and the unscoped `/mcp` endpoint has no environment
scoping, so a tool there that walks every environment, or whose environment or package argument is
optional, widens what a caller sees. A package-scoped MCP URL already pins both
(`mcp/package_scope.ts`). Caller Malloy text (`compile_model`) passes the caller-text guard. The
tools-list and `get_context` goldens under `src/mcp/testdata/` are the contract diff: read a change
there as a removed argument, a changed default or a changed description.
