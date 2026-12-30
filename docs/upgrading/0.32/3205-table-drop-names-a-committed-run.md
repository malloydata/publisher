---
section: clients
breaking: yes
situation: A `drop-materialized-table` request for a table with no ownership mark, where `materializationId` names a run that did not commit the table, such as a failed or cancelled one; or, on a managed DuckLake connection, for a table outside `main` and `readableSchemas`
before: the route drops the table, and answers 204
after: the table stays, and the route answers 409 `TABLE_OWNERSHIP_UNVERIFIED`
action: name the committed run that built the table, or drop the table in the database; for a schema you took out of `readableSchemas`, put it back for the drop ([the drop route](../../materialization.md#the-drop-route))
check: Find scripts that send `drop-materialized-table` with the `materializationId` of a failed or cancelled run.
---
