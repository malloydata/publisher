---
"@malloy-publisher/server": patch
---

Follow-ups from the review of the intro-to-Publisher tour, in the bundled eval-loop skill and the data-app kit

The bundled skills and the built-in logs app pick up fixes from the review of #2371. In the eval loop, the keep rule (version 6) no longer reruns a target whose golden was doubted only with the edit. A stable pass lost on a doubted golden must now be explained. When a doubted question gets no verdict with the edit, the decision waits for the golden to be repaired. `optimize` now fails its run when a push, a recording build or a diagnosis fails, and it takes `--skip-set-audit`. Answering voided answers again stays inside the run's budget. A pinned replay ignores another version's stale state. The simulator matches a stored view or named query against the plan's answer tables, and it prunes rollup candidates within each coverage group instead of comparing every pair. `[optimize] serve` is now a valid config key. In the optimization app, a pull request link must be http(s) and a long history no longer shows partial totals. In the data-app kit, a table search checks each column's type once rather than once per row.
