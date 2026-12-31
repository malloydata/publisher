---
"@malloy-publisher/server": patch
---

MCP and REST answer an error with the same text

**[fix] An MCP tool answers an unexpected internal error the way the REST API does.** An error the REST API generalizes to "Internal server error." is generalized over MCP too, with the detail in the server log. A refused filesystem access (EACCES, EPERM, EROFS) is named on both transports, where MCP used to report it as a missing resource.

**[fix] `GET …/models/{path}` answers a model that does not exist, or a notebook, with the same 404 text as a model off the package's published surface**: `No queryable model "<path>".`, as the query route already does.
