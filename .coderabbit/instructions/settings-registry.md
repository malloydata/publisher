---
id: settings-registry
paths:
  - "packages/server/src/settings/registry/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

The key gives every name: variable `PUBLISHER_` + UPPER_SNAKE, flag `--kebab-case` (`--no-` for
booleans), file key = key. Flag a hand-chosen name, an alias for a name that never shipped, and a
`secret: true` setting with a flag or a file value that is not a whole `${VAR}`. A flag that takes a
value also goes in `SERVER_VALUE_FLAGS` (`packages/create-malloy-package/src/scaffold.ts`).
