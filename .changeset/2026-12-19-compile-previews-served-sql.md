---
"@malloy-publisher/server": patch
---

`/compile` with `includeSql` previews the SQL serving runs, a `#(materialize)` table included

At `append` scope, a query a bound `#(materialize)` table answers previewed the live SQL over the base tables, though the query ran on the table. `sql` is now the SQL the query route would run, routed by the served model; a query that answers live (no table bound, or past its window) still previews the live SQL, and a preview the served model cannot route keeps the compile's own SQL rather than failing the compile. `file` and `package` scope are unchanged.
