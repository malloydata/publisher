---
id: routes
paths:
  - "packages/server/src/controller/**"
  - "packages/server/src/routes/**"
  - "packages/server/src/server*.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Every route is in `api-doc.yaml`. The `/projects/...` routes (`server-old.ts`) are deprecated
aliases with no spec and no header, kept for old clients such as `@malloydata/db-publisher`: flag a
new `/projects` route or caller, and an `/environments` change its alias no longer mirrors. Errors
go through `errors.ts`; a long request observes `disconnectSignal`.
