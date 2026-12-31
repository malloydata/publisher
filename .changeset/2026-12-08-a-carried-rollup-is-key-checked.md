---
"@malloy-publisher/server": patch
---

A `#(rollup)` table a later version joins on its grain is rebuilt so its key check reads the rows it groups

A rollup's key checks run only when its table is written, so a table carried over from an earlier run kept the contract it was built with. When a later version added a `join_one` on the rollup's grain without changing its address, the table was carried with no verdict for that join, and queries through the join were not answered from the rollup until someone forced a rebuild. A run now rebuilds such a rollup, as it rebuilds a pair table missing a leaf key check, so the check is taken over the rows the table groups, never over the base's rows today. A check that cannot run is recorded as not passed, so the table is not rebuilt again only for it.
