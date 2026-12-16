---
"@malloy-publisher/server": patch
---

DuckLake tables are drift-checked like any input

- **A table in a DuckLake database, managed or not, is checked by the binding check.** A DuckLake connection reads a table under its own catalog (`lake.orders`), which the check took for an extract's target and never read, so a dropped column reached callers as the warehouse's raw 400. Now a column dropped or retyped there, or the table dropped, answers `409 SOURCE_REFUSED` (`load-type-field-*`, `load-table-missing`) for the sources that read it while the rest serves, and heals on the next passing check. Under enforce the table compiles against the version's contract. A table a managed connection moves to its storage destination is checked too. Only an extract's target, answered at one of its connection's extract addresses, is left to the extract binder.
- **A query-started re-check that refuses nothing backs off**, doubling its interval as an incomplete re-check does, so a query the warehouse rejects for another reason does not reload the version every minute.
