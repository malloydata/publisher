---
"@malloy-publisher/sdk": patch
"@malloy-publisher/server": patch
---

A filter dropdown's search is cancelled when you type on

Searching a long filter list sent a query each time typing paused, and left the earlier ones running. On a slow database, one name could hold every session of the connection. The earlier search is now cancelled as soon as the text changes, the box is cleared or the list is closed, so each dropdown has at most one search request open. MySQL and Trino still run a cancelled query to its end.
