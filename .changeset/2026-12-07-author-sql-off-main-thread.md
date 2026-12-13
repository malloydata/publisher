---
"@malloy-publisher/server": patch
---

A package load no longer walks its models for author SQL on the main thread

**[perf] The load worker reads each model's author SQL.** At load, Publisher checks every `.sql()` source, `.table()` path and `sql_*` expression on a DuckDB connection against what raw SQL may read. Finding them meant walking each compiled model on the main thread, the larger part of that check's cost. The load worker now finds them and sends the list with the compiled model, so the main thread only parses the SQL the list names. A large package spends less main-thread time per load and reload. Refusals, codes and messages do not change. **What to do:** nothing.
