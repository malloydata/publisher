---
"@malloy-publisher/server": patch
---

A package loads faster when it stores few tables, or none

Since 0.28.0 a load parsed every model file a second time and walked every definition, to compute the addresses of the package's stored tables. A package that stores nothing now skips that step, and one that stores tables parses only the models that declare them and what those import, reading each definition once. No stored table's address changes, so nothing is rebuilt.
