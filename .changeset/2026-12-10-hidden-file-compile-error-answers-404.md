---
"@malloy-publisher/server": patch
---

A query to a file off the package's surface that does not compile now answers like any hidden file: the same 404 (`No queryable model "<file>".`), on REST and MCP alike, unless the caller asked to see hidden files.
