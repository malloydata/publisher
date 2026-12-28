---
"@malloy-publisher/skills": patch
"@malloy-publisher/server": patch
---

The Malloy analysis guide teaches query forms that run on every database

SQL Server refuses `nest:`, `all()`, regular expressions and true/false result columns. `malloy-analysis` now gives the form to write instead of each, whichever database the model is on, and tells the agent to fix a query the database refuses rather than stop. The error table in `malloy-queries` has the nested-query error too.
