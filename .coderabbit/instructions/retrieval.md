---
id: retrieval
paths:
  - "packages/server/src/retrieval/**"
  - "packages/server/src/mcp/package_catalog.ts"
  - "packages/server/src/settings/registry/provider_names.ts"
  - "packages/server/src/settings/registry/retrieval_defaults.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

LLM calls go through `llm/llm_calls.ts` (pooled, budgeted). A provider error degrades the answer
rather than failing the request or the build, and reaches a caller only through `publicMessage`.
Flag results that depend on the order calls complete in. A prompt or ranking change moves the
retrieval replay snapshots, which the review does not see: ask which answers changed.
