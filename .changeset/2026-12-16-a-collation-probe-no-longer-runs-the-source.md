---
"@malloy-publisher/server": patch
---

A Postgres source's collation is read without running the source

**[fix] Reading a Postgres column's collation no longer executes the source's SQL.** The read took one row from the source, so a slow source (an expensive view, or one that sleeps) held a catalog session for as long as it ran. Two of them starved every schema read on that database, and a package load failed with a 503 `DatabaseBusyError`. The collation is fixed when the query is parsed, so the read now asks for no rows and answers at once.
