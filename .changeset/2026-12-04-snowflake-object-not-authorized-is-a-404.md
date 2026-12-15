---
"@malloy-publisher/server": patch
---

A Snowflake table or schema the connection's role cannot see now answers 404, not 502

When Snowflake answers "does not exist or not authorized" (its error 002003),
the table lookup, the table listing, a table's stats, a SQL source, a SQL
query and a temporary table now answer 404 with `reason: TABLE_NOT_FOUND`.
Before, they answered 502 "Upstream connection error", or 500 for a table
listing or a table's stats, as if the connection were broken. Snowflake gives
the same answer for an object that is absent and for one the role has no USAGE
on, so the message says it may be either. To read the object, grant the
connection's role USAGE on its database and schema.

The connection's own database and schema, as its config names them, keep the
5xx. Every request on the connection reads them, so losing access to one is an
outage that should page, not one caller's mistyped name.
