---
id: tests
paths:
  - "**/*.spec.*"
  - "**/*.test.*"
  - "**/tests/**"
  - "e2e/**"
  - "hammer/**"
  - "packages/server/k6-tests/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Test and benchmark code, which does not ship. Flag a test that cannot fail, passes for the wrong
reason, or is flaky (timing, ordering, shared state, real network).
