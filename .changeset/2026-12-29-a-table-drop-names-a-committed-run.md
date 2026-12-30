---
"@malloy-publisher/server": minor
---

Dropping a stored table that has no ownership mark needs the run that built it

**[breaking] `drop-materialized-table` answers 409 `TABLE_OWNERSHIP_UNVERIFIED` for a table with no ownership mark when the run that `materializationId` names did not commit it.** That is a failed or cancelled run, or one that planned the table and did not build it. Before, the route answered 204 for such a run. Now the table stays. A table that carries the package's mark is dropped as before, whichever run is named, with one exception: on a managed DuckLake connection, a table outside `main` and the connection's `readableSchemas` is never dropped, and the route answers the same 409.

**What to do.** Name the committed run that built the table, or drop the table in the database. For a schema you took out of `readableSchemas`, put it back for the drop. See [the drop route](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#the-drop-route).
