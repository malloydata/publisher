---
"@malloy-publisher/skills": patch
"@malloy-publisher/server": patch
---

The Malloy query guide teaches text matching that runs on every database

`malloy-queries` said to match text with a regular expression and called `name ~ '%text%'` wrong. SQL Server cannot run regular expressions, and the `%` form runs on every database Malloy supports. The guide now teaches the `%` form first, and says that SQL Server also has no true/false result columns.
