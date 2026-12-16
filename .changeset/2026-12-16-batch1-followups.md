---
"@malloy-publisher/server": patch
---

Freshness checks and status: fewer repeated warnings, the same checks at compile, and no early due time

- **A rollup that follows a stored base is not warned again for the base's `freshness.max`.** `freshness-max-below-window` and `freshness-max-below-schedule-gap` are reported once, on the base, instead of again on each rollup that declares no max of its own.
- **A package-scope compile reports the `#(index)` freshness checks a load reports** (`freshness-schedule-with-window` on an index window, `freshness-key-on-follower`, `freshness-fallback-not-allowed`, `freshness-key-unknown` for `refresh=`).
- **Status claims no package-scoped `nextDueAt` before it has read the package's version rows**, when it cannot yet tell which version is the newest active one the scheduler fires for.
- A versioned package delete also forgets the manifests its versions last bound, so a version published again under one of its ids never falls back to one of them.
