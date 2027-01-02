---
"@malloy-publisher/skills": patch
"@malloy-publisher/server": patch
---

The Malloy analysis guide says how to group by a date worked out from today on SQL Server

SQL Server refuses a `group_by:` that renames a field worked out only from `now`. `malloy-analysis` now gives two forms to use instead.
