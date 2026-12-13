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
