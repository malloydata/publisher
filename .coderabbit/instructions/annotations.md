---
id: annotations
paths:
  - "packages/server/src/service/core/annotations/annotation_reader.ts"
  - "packages/server/src/service/deprecated/**"
  - "scripts/consistency-scan/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

A malformed annotation fails the publish and the load; a valid one that cannot be served here is
served live with a coded, counted publish warning, never refused. Refusing something that used to
load (a route moved to failing, a key retired) is breaking: a package that loaded no longer loads
(RELEASING.md). When Publisher starts refusing more, `scripts/consistency-scan/` gets the matching
rule, since it must keep agreeing with the server.
