---
"@malloy-publisher/skills": patch
"@malloy-publisher/server": patch
---

The Malloy analysis guide teaches query forms that also run on SQL Server

SQL Server refuses `nest:`, `all()`, regular expressions and true/false result columns. `malloy-analysis` now gives the form to write instead of each, and tells the agent to fix a query the database refuses rather than stop. The error table in `malloy-queries` has the nested-query error too.
