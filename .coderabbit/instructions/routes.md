---
id: routes
paths:
  - "packages/server/src/controller/**"
  - "packages/server/src/service/package/versioned_patch.spec.ts"
  - "packages/server/src/service/package/versioned_patch.ts"
  - "packages/server/src/service/versions/manifest_location.spec.ts"
  - "packages/server/src/service/versions/manifest_location.ts"
  - "packages/server/src/routes/**"
  - "packages/server/src/boot/server*.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Every route is in `api-doc.yaml`. The `/projects/...` routes (`server-old.ts`) are deprecated
aliases with no spec and no header, kept for old clients such as `@malloydata/db-publisher`: flag a
new `/projects` route or caller, and an `/environments` change its alias no longer mirrors. Errors
go through `errors.ts`; a long request observes `disconnectSignal`.

A route that runs caller SQL, returns table statistics or schema, writes an environment, package,
model or connection, exposes materialization run records or drops a table is an operator action: it
goes on the gateway block list in docs/security-posture.md, and an operator write honors
`frozenConfig`. Every route is addressed under one environment; a new listing across environments
widens what a caller sees. Malloy text that arrives in a request (`/compile`, an overlay, a report)
passes the caller-text guard before it compiles. A query path passes its signal to the driver; a
timeout answers 504 and a disconnect 499, never a late answer (docs/configuration.md, "Cancelling a
running query"). A new static or HTML path sits behind the `frame-ancestors` middleware. A status
changed on a request that was succeeding, or a changed default, is breaking.
