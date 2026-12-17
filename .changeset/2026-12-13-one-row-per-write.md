---
"@malloy-publisher/server": patch
---

Every write to the store changes only the rows it is about, and every record carries a revision

**[changed] A request writes only its own rows.** A connection write reads and writes that connection's row and nothing else. An environment PATCH writes what its body carried, in one transaction, before anything in memory changes: a readme alone is the environment's description, and a connection or storage destination list is that list's new state. Before, every environment create or PATCH rewrote every connection, destination and package row. A PATCH whose write fails now changes nothing and answers `500` (`{"code":500,"message"}`) with a message that says so, where before it could leave some rows written. A config load, a reload or a boot writes the environment's lists in one transaction too, and a package row only where none exists, so it never writes over a versioned package's row.

**[new] Each environment, package, connection, storage destination and version record carries a `revision`** (migration 0023), which each update moves by one, for the v1 API's `ETag` and `If-Match`. Environment and package rows no longer hold a copy of the API's JSON: migration 0024 clears their `metadata` column, which nothing reads, this release or the one before; a copy the operator wants kept must be taken before upgrading. Both migrations are compatible with the release before, so a rollback opens the store. **What to do:** nothing.
