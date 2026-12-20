---
id: materialization
paths:
  - "packages/server/src/service/materialization/**"
  - "packages/server/src/service/admin/storage_table_load.spec.ts"
  - "packages/server/src/service/admin/storage_table_load.ts"
  - "packages/server/src/service/query/live_big_integers.spec.ts"
  - "packages/server/src/service/query/live_big_integers.ts"
  - "packages/server/src/service/query/live_float4.spec.ts"
  - "packages/server/src/service/query/live_float4.ts"
  - "packages/server/src/service/query/model_serving.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Standalone, the opt-in scheduler drives one-phase builds. Under a control plane the host drives
two-phase builds, the scheduler stays off and skips packages with a `manifestLocation`,
`forceRefresh` does nothing and `reseed` rebuilds (docs/materialization.md). Flag a change that lets
the scheduler or a local run act on a host-driven package. Deleting a materialization removes
records, not tables.

A stored answer is admitted only through `admitRead` and then `govern()`; a fact that cannot be read
fails closed and answers live, and no table is built over a gate reached only through a join
(docs/materialization.md, "The rules a stored answer is held to"). Publisher drops a table only when
it can prove the table is its own (docs/materialization.md, "The rename rule"); a run delete removes
records; a table at an author's exact `name=` outside `scope: "version"` is kept and listed, never
reclaimed. A content address hashes the connection digest and the build SQL, never a credential:
changing what is hashed re-addresses every table, a silent full rebuild after the upgrade. A member
added to the materialization facade, or to an allowlist in `materialization_allowlists.mjs`, is a
reviewed widening.
