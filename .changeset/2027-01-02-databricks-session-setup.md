---
"@malloy-publisher/server": patch
---

A query on a Databricks connection waits until its session is set up

**[fix] A Databricks session is set to UTC, to the connection's default catalog and schema, and by its `setupSQL` before any query runs on it.** Before, a query that arrived in the first moments after a start, while that was still going on, ran without the rest of it. After a statement of the setup had failed, every later query did, until the connection was opened again. Such a query could read an unqualified table name (`orders`) in the workspace's own default catalog or schema, which is another table's data where one of that name exists there, and could put a row near midnight on another day. A table named with its catalog and schema (`main.sales.orders`) was never read from the wrong place.

Now every query waits for the one setup. When the setup fails, the queries that waited for it fail as a fault of the connection (502, where they answered 400), and the next query opens a new session and runs the whole setup again.

**Who is affected:** deployments with a `databricks` connection whose models name tables without their catalog or schema, or group by day, or that rely on its `setupSQL`. **What to do:** check that each Databricks connection's default catalog, default schema and setup statements are right. Where one of them always fails, only the first query failed until now; from this release every query on that connection answers 502 until it is corrected. If a stored table was built from such a connection by an unqualified table name, or by day, run a full build once.
