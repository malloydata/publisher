---
"@malloy-publisher/server": patch
---

A store transaction that failed part-way is never reported as saved

When a statement in a transaction fails, DuckDB 2.0 and Postgres both undo the whole transaction, yet answer its commit without an error. Publisher now checks for this on both kinds of store, so a change that was undone fails instead of answering as saved. No request is known to have been affected.
