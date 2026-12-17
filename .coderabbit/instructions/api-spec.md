---
id: api-spec
paths:
  - "api-doc/**"
  - "admin-api-doc.yaml"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

`api-doc/v0/` is the source of truth for the served REST API: its parts are joined into
`api-doc.yaml`, and the server's types and the SDK and CLI clients are generated from that at build
time. Resources live under `/environments`; flag a new
`/projects` path. Flag a removed or renamed endpoint, field or parameter, a changed default, or a
changed status for a succeeding request, without a `!` title. `api-doc/v1/` is the planned v1
API, not served yet.
