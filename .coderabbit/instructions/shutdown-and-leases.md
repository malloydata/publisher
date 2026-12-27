---
id: shutdown-and-leases
paths:
  - "packages/server/src/service/server_root/health.ts"
  - "packages/server/src/service/query/query_concurrency.ts"
  - "packages/server/src/storage/duckdb/run_lease.ts"
  - "packages/server/src/liveness.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Shutdown order in `health.ts` is load-bearing: readiness fails, work drains, servers close, the
logger closes last; a new listener joins `otherServers`. A materialization run renews its lease
(`run_lease.ts`); one that stops renewing may be swept as abandoned.

Probes: liveness fails for the store, and under `strict` for an unrecoverable connection; plain
liveness never fails for one connection or package; readiness does not fail for one broken package
unless strict; probe bodies carry names, never causes, because a cause can quote SQL or model text
(docs/configuration.md, "Readiness probes").
