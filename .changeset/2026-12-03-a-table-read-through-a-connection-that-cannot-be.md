---
"@malloy-publisher/server": patch
---

A table read through a connection that cannot be opened says why

**[fix] A model that reads a table through a connection Publisher cannot open now reports the reason at that line, in `--check`, in `get_status` `loadErrors`, in a reload and in `compile_model`.** Before, the line said only `import reference failure (failed-to-fetch-table-schema)`, and the reason appeared nowhere, not even in the log. Two cases change most:

- A connection the environment does not have: `No connection named "nosuch_connection" found in config; the connections configured here are "bq_demo", and each package's own "duckdb"`. A query caller's 424 for a deleted connection keeps its old text, without the list, so a caller behind a gateway learns no connection names from it.
- A `publisher` proxy connection whose remote answers 401: `Connection "bq_demo": the remote Publisher refused this connection's access token (HTTP 401).`, followed by the fix for a Credible connection, which is `cred login`. A 403 says the token is not allowed to use the connection.

Any other failure to open the connection is reported as its own error, with the connection's configured credentials and secret shapes masked as the connection test masks them. Errors that follow from the unreadable table, such as `'order_id' is not defined`, are still listed after it.

Covers #2183
