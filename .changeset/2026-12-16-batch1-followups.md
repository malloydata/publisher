---
"@malloy-publisher/server": patch
---

Freshness checks and status: fewer repeated warnings, the same checks at compile, and no early due time

- **A rollup that follows a stored base is not warned again for the base's `freshness.max`.** `freshness-max-below-window` and `freshness-max-below-schedule-gap` are reported once, on the base, instead of again on each rollup that declares no max of its own.
- **A package-scope compile reports the `#(index)` freshness checks a load reports** (`freshness-schedule-with-window` on an index window, `freshness-key-on-follower`, `freshness-fallback-not-allowed`, `freshness-key-unknown` for `refresh=`).
- **Status claims no package-scoped `nextDueAt` before it has read the package's version rows**, when it cannot yet tell which version is the newest active one the scheduler fires for.
- A versioned package delete also forgets the manifests its versions last bound, so a version published again under one of its ids never falls back to one of them.
- **A completed run keeps `metadata.deprecations`.** The deprecated host inputs a run read were recorded when it was created and lost when it committed.
- **A stored table whose reader spells its type the way another release does (`TIMESTAMPTZ` and `TIMESTAMP WITH TIME ZONE`, `BOOL` and `BOOLEAN`) is no longer retyped**: it keeps serving, and an extract over it is no longer refused.
- **Status reports `nextDueAt` as now for a bound table with no `dataAsOf`**, which serving already reads as expired.
- **Every automatic reclaim keeps a table a registered version's build manifest names, loaded or not**, as a caller's drop already refuses to drop it; while such a manifest cannot be read, a reclaim drops nothing.
