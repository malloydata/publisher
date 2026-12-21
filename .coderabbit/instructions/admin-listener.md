---
id: admin-listener
paths:
  - "packages/server/src/boot/admin_server.ts"
  - "packages/server/src/routes/admin.ts"
  - "packages/server/src/routes/host_origin_guard.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

The admin listener answers only a loopback Host or one in `PUBLISHER_ADMIN_ALLOWED_HOSTS`, and
refuses a foreign `Origin` or a cross-site `Sec-Fetch-Site`; only the health routes (and metrics on
an admin-only process) are exempt. A new admin route sits behind that guard
(docs/security-posture.md, "The trust boundary").
