---
"@malloy-publisher/server": patch
---

SQL literals on Trino, Presto and SQL Server, identifier quoting and annotation routes follow Malloy's own rules

On Trino, Presto and SQL Server, Publisher now writes a SQL string through Malloy's dialect literal,
so a value holding a line break is written in the dialect's escaped form (it reads back the same).
Identifiers are quoted through Malloy's dialect rules. A note on a bracketed punctuation route such
as `#(_)` is now listed in a given's `annotations`, as Malloy routes it. A backquoted source name
holding `@` is no longer confused with a shorter name when a stored table is matched to its source.
No API value, code, route or response shape changes.
