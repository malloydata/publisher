---
"@malloy-publisher/skills": patch
"@malloy-publisher/server": patch
---

The Malloy guides say what to write on SQL Server instead of a nested query

SQL Server cannot run `nest:`. `malloy-analysis` now gives the flat query to write instead, next to SQL Server's other two limits (no regular expressions, no true/false result columns), and tells the agent to fix a query the database refuses rather than stop. The error table in `malloy-queries` has the nested-query error too.
