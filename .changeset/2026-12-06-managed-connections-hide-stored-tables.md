---
"@malloy-publisher/server": minor
---

A managed connection's raw SQL, table listing and other packages no longer reach Publisher's stored tables

**[breaking] A table Publisher stores on a `managed` DuckLake connection is read only through the model that stores it.** A `#(materialize)` or `#@ persist` build on a managed connection writes its table into `main` or a `readableSchemas` schema, where the connection's raw SQL and another package's `.table()` could read it by name: past its source's `#(access_filter)` or `#(authorize)`, and with rows its base has since deleted until its next rebuild. Now the `sqlQuery`, `sqlSource` and `extractDescribe` routes refuse SQL that names one (400), the table listing leaves it out, a table, collation or stats read of it answers 404, and a package whose `.table()` or `.sql()` source names another package's stored table fails its load with a line naming it. Serving, builds, drops and reclaims are unchanged. A table is known as stored by its ownership mark, or on the routes also by a run record; if those cannot be read, the route answers 503 and the load fails. **What to do:** a package that reads another package's stored table by name reads the base table instead.
