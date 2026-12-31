<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# mcp

## Purpose

The MCP adapter: the one MCP server and its tools (`get_context`, `execute_query`,
`compile_model`, `reload_package`, `list_packages`, `get_status`, the skill and report tools).
The tool contract agents read is [`docs/ai-agents.md`](../../../../docs/ai-agents.md).

## Interface

**Public files:** `server.ts`.

- [`server.ts`](./server.ts): `initializeMcpServer`, which registers every tool against the
  `McpServices` the composition root hands it.

## Domain model

None of its own. A tool's reply is an envelope ([`tool_response.ts`](./tool_response.ts),
[`query_envelope.ts`](./query_envelope.ts)) within a reply budget
([`reply_budget.ts`](./reply_budget.ts)); a package-scoped connection
([`package_scope.ts`](./package_scope.ts)) holds every tool to one package.

## Architecture

- [`tools/`](./tools): one module per tool, each with a `register…Tool` function.
- [`register_tool.ts`](./register_tool.ts) wraps every tool: logging with given values masked,
  errors, metrics. [`tool_schema.ts`](./tool_schema.ts) holds shared input schemas.
- [`error_messages.ts`](./error_messages.ts) and [`malloy_error_text.ts`](./malloy_error_text.ts)
  word the errors agents read.
- An adapter (R16); R2 lets it import a controller's type, never construct one.
- [`testdata/tools_list.golden.json`](./testdata/tools_list.golden.json) pins the tool list
  (`server.tools_list.spec.ts`).

## Where to start reading

1. [`server.ts`](./server.ts)
2. [`register_tool.ts`](./register_tool.ts)
3. [`tools/get_context_tool.ts`](./tools/get_context_tool.ts) and
   [`tools/execute_query_tool.ts`](./tools/execute_query_tool.ts)
