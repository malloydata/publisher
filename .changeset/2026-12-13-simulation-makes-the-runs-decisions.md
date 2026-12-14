---
"@malloy-publisher/server": patch
---

Simulated materialization makes the run's decisions with the run's functions

A simulated build now walks the tables in the run's build order and decides each one with the
function the run uses: the pair-table leaf key gate, the inlined `join_one` checks (counted, so
no key value comes back), and a strict render over the tables predicted before it, which refuses a
table whose upstream was left out. It no longer keeps hand copies of those rules. Two predictions
change, both where the simulation disagreed with the run that follows it:

- A `#(materialize)` table whose inlined `join_one` a run refuses (its key repeats, or its key
  types or collations are not proved) is left out and answered live, logged with the step
  `inline_join`. Before, it was predicted built and served.
- A persisted view or named query the plan builds over its upstreams' tables is rendered as the
  run renders it, so one over an upstream that was left out is left out too
  (`upstream_not_built`). Before, it was predicted built.

See [docs/materialization.md](docs/materialization.md#simulated-materialization).
