---
"@malloy-publisher/server": patch
---

Simulated materialization makes the run's decisions with the run's functions

A simulated build now walks the tables in the run's build order and decides each one with the
function the run uses: the pair-table leaf key gate, the inlined `join_one` checks (counted, so
no key value comes back), and a strict render over the tables predicted before it, which refuses a
table whose upstream was left out. It no longer keeps hand copies of those rules. One prediction
changes, where the simulation disagreed with the run that follows it: a `#(materialize)` table
whose inlined `join_one` a run refuses (its key repeats, or its key types or collations are not
proved) is left out and answered live, logged with the step `inline_join`, and so is a persisted
view or named query over its table (`upstream_not_built`). Before, both were predicted built and
served.

See [docs/materialization.md](docs/materialization.md#simulated-materialization).
