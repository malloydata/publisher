---
"@malloy-publisher/server": patch
---

Multi-statement deletes and retrieval writes commit whole or not at all

**[fix] Pruning removed connections or storage destinations, saving a package's search catalog, and deleting a package's or environment's retrieval rows now each run in one transaction (pre-existing, 0.18.10 and earlier).** A failure or crash part-way used to leave some rows removed and others not: a pruned connection or destination that came back on the next boot, a catalog table emptied with nothing written back, or a package's search-index rows deleted but its stored warehouse values (`dimension_values`) left. Now all of the rows go or none do, and the next boot reads the state the failed write started from.

**[fix] Deleting a package or an environment now removes its retrieval rows in the same commit as its own rows, and waits for it.** Before, the retrieval clean-up was started, not awaited, before the package row was deleted, so a crash between the two (or a clean-up that failed) left retrieval rows, stored warehouse values among them, that nothing collected. A clean-up that fails is still logged and counted (`publisher_retrieval_purge_failures_total{scope}`) and the delete still completes, without it.

**[fix] Deleting a package's last version removes the version and the package in one transaction.** Before, a crash between the two left a package row with no versions, which reported a load error ("Package manifest for … does not exist") on every boot and kept an orphan folder. Now both rows go or neither does, and the package's retrieval rows go in the same commit. A publish of the package in flight still defers the package's removal, as before.
