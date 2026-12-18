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
load worker, which holds no native state and reaches connections through `package_load/protocol.ts`.
Publisher authenticates no one; its access controls hold behind the gateway
(docs/security-posture.md).

Main thread: walking a whole ModelDef, compiling Malloy, building a `QueryModel`
(`loadModelFromDef`), computing metadata, or looping over sources, `#(index)` dimensions or a
package's declarations (extracts, rollups, persisted sources) does not run on the main thread in
`/status`, a bind or re-bind, a listing, a poll, or the parts of a load outside the load worker:
`compileConnections` before it (the extract scan and re-root) and the load's tail after it (the
build plan, `refreshExtracts`, the gates). While such work runs every request waits, `/status`
included, and a host that polls `/status` reads a server held for a few seconds as down. A loop
that must stay there yields every 10 ms, and a plan crosses to the worker as plain data
(docs/performance-profile.md).

A Malloy translation is the expensive step: `new Runtime(...).loadModel(text)` parses and
translates the whole text and every import from scratch, about 0.3 s for a source of a few hundred
fields. Translating once per item, or once per use of an item (its shape, prediction, re-root,
build SQL, describe), costs items × uses translations of whatever the items share: flag it. What
the items share is translated once per load and extended per item (`extendModel`), on one
`Runtime` per load so imports stay translated. Items take turns by yielding between them, never by
chaining each item's whole compile behind the last, which also serializes the schema reads at the
origin inside it.

The main-thread A/B in CI drives only its storm's operations over its fixtures' packages: a load
step for a kind of declaration no fixture declares is not measured, and the check passes whatever
it costs. Judge such work at worker size (tens of declarations over a source of hundreds of
fields), and ask for a test that bounds its translations per load or a fixture that declares it.

New long-running work (a background loop,
scheduler, pool, heavy route or detached job) is counted by the memory governor
(`package_memory_governor.ts`), or the governor can declare the pod stuck and exit, and a heavy path
goes through admission and the per-pod concurrency gate (`query_concurrency.ts`). The logs store and
the access record are readable by anyone who reaches the server: a new field is a disclosure, and
carries an error's code, never its message or a `#(secure)` value.
