---
"@malloy-publisher/server": patch
---

A `#(rollup)` table carried from an earlier run is key-checked when a later version joins it on its grain

A rollup's key checks ran only when its table was written, so a table carried over from an earlier run kept the contract it was built with. When a later version added a `join_one` on the rollup's grain without changing its address, the table was reused with no verdict for that join, and queries through the join were answered from other tables (or live) instead of the rollup until someone forced a rebuild. A run now runs each key check the plan holds that a carried rollup's contract lacks, alone, without rebuilding the table, and records it in the table's contract.
