---
"@malloy-publisher/server": patch
---

A Snowflake table or schema the connection's role cannot see now answers 404, not 502

When Snowflake answers "does not exist or not authorized" (its error 002003),
the table lookup, the table listing, a SQL source and a SQL query now answer
404 with `reason: TABLE_NOT_FOUND`. Before, they answered 502 "Upstream
connection error", or 500 for a table listing, as if the connection were
broken. Snowflake gives the same answer for an object that is absent and for
one the role has no USAGE on, so the message says it may be either. To read
the object, grant the connection's role USAGE on its database and schema.
