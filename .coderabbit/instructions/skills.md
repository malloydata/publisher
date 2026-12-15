---
id: skills
paths:
  - "skills/**"
  - "manifests/**"
  - "packages/skills/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Skills ship through npm, MCP prompts and `.claude/skills/`; `manifests/publisher-local.json` decides
which. Flag a shared skill that names a tool, annotation or command this server lacks, and any
`credible-*` skill. Registration, references, description length and the bundle are checked in CI.
