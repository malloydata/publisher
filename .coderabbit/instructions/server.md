---
id: server
paths:
  - "packages/server/src/**/*.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

The server has one mechanism for each concern (REVIEW.md, "Always check"): errors in `errors.ts`
with an `ERROR_TABLE` row; `errorCodeOf` and `redactSensitive` in logs;
`lazyCounter`/`lazyHistogram` with low-cardinality labels; `path_safety.ts` for paths;
`quoteIdentifier`/`escapeSQL` for SQL; `settings.get`, `externalEnv()` and `referencedVariable()`
for configuration. Flag code that goes around one. Work that grows with a model runs in the package
load worker, which holds no native state and reaches connections through `package_load/protocol.ts`.
Publisher authenticates no one; its access controls hold behind the gateway
(docs/security-posture.md).
