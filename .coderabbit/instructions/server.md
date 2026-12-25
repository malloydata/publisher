---
id: server
paths:
  - "packages/server/src/**/*.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

The server has one mechanism for each concern (REVIEW.md, "Always check"): errors in `errors.ts`
with an `ERROR_TABLE` row; `errorCodeOf` and `redactSensitive` in logs;
`lazyCounter`/`lazyHistogram` with low-cardinality labels; `path_safety.ts` for paths;
`quoteIdentifier`/`escapeSQL` for SQL; `settings.get`, `externalEnv()` and `referencedVariable()`
for configuration. Flag code that goes around one. Work that grows with a model runs in the package
load worker, which holds no native state and reaches connections through `service/package/load/protocol.ts`.
Publisher authenticates no one; its access controls hold behind the gateway
(docs/security-posture.md).

Main thread: walking a whole ModelDef, compiling Malloy, building a `QueryModel`
(`loadModelFromDef`), computing metadata, or looping over sources or `#(index)` dimensions does not
run on the main thread in `/status`, a bind or re-bind, a listing, a poll or the parts of a load
outside the load worker; a loop that must stay there checks a 10 ms yield budget between short
items, and a plan crosses to the worker as plain data (docs/performance-profile.md). What runs on
the main thread, what costs it time and at what scale is in docs/architecture.md ("The main thread
and the load workers"): judge a change against that, not at the size of the tests. The main-thread
A/B in CI drives only its storm's operations over its fixtures, so it is no evidence for a path they
do not reach. New long-running work (a background loop, scheduler, pool, heavy route or detached
job) is counted by the memory governor (`package_memory_governor.ts`), or the governor can declare
the pod stuck and exit, and a heavy path goes through admission and the per-pod concurrency gate
(`query_concurrency.ts`). The logs store and the access record are readable by anyone who reaches
the server: a new field is a disclosure, and carries an error's code, never its message or a
`#(secure)` value.
