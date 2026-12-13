---
id: api-spec
paths:
  - "api-doc.yaml"
  - "api-doc.v1.yaml"
  - "admin-api-doc.yaml"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

`api-doc.yaml` is the source of truth for the served REST API; the server's types and the SDK and
CLI clients are generated from it at build time. Resources live under `/environments`; flag a new
`/projects` path. Flag a removed or renamed endpoint, field or parameter, a changed default, or a
changed status for a succeeding request, without a `!` title. `api-doc.v1.yaml` is the planned v1
API, not served yet.
