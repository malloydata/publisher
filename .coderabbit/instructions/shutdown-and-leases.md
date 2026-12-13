---
id: shutdown-and-leases
paths:
  - "packages/server/src/health.ts"
  - "packages/server/src/query_concurrency.ts"
  - "packages/server/src/storage/duckdb/run_lease.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Shutdown order in `health.ts` is load-bearing: readiness fails, work drains, servers close, the
logger closes last; a new listener joins `otherServers`. A materialization run renews its lease
(`run_lease.ts`); one that stops renewing may be swept as abandoned.
