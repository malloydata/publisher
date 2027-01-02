---
"@malloy-publisher/server": patch
---

A DuckDB connection that is being closed no longer opens again

Publisher closes a package's DuckDB connection when the package is reloaded or unloaded, and after a publish has read what it needs. If a statement started at the very moment of the close, the connection could open once more. The statement then ran on a new DuckDB database that nothing closed, and its memory and threads stayed in use until the server restarted.

Such a statement is now refused, as one that starts a moment later always was: `DuckDB connection "duckdb" is closed`, or a 503 to try again if the DuckDB under the connection failed. You do not have to do anything.
