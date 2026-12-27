---
"@malloy-publisher/server": patch
---

A simulated table with a freshness window answers its queries

Under `--materialize-simulate`, a source, rollup or package with a `freshness.window=` or `freshness.max=` was past its bound from the start: its queries were reported as live (`STALE`), or refused under `freshness.fallback="refuse"`. Now a simulated table is always fresh, however long the session runs, and is never due (no `nextDueAt`). Real builds are unchanged. See [simulated materialization](docs/materialization.md#simulated-materialization).
