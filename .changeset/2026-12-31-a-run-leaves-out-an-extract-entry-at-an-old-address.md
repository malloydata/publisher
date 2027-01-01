---
"@malloy-publisher/server": patch
---

A run's manifest no longer holds an extract's entry at an address its target has left

After a connection was edited to lead to another database, an extract has a new address. The next run's manifest held the entry it built and the one that was bound before, at the old address. Bound whole, that manifest had two entries for one target, which bind neither, and every reader answered 409 `EXTRACT_AWAITING_BUILD`. The old entry is now left out.
