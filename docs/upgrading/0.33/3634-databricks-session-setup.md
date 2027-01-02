---
section: operators
breaking: no
situation: A `databricks` connection where a statement of the session's setup always fails: its default catalog, its default schema or a statement of its `setupSQL`
before: only the first query failed, with 400. Every later query ran without the rest of the setup, so an unqualified table name could be read in the workspace's own default catalog or schema, and a row near midnight could count on another day
after: every query on that connection answers 502 until the setup is corrected, and each new try opens a new session and runs the whole setup. A query that arrives while the setup runs waits for it
action: correct the connection's default catalog, default schema and `setupSQL` before you upgrade. If a stored table was built on such a connection from an unqualified table name, or by day, run a full build once after the upgrade
check: Run the setup of each `databricks` connection in the workspace, as the connection's own user: `SET TIME ZONE 'UTC'`, `USE CATALOG <default catalog>`, `USE SCHEMA <default schema>`, then each statement of `setupSQL`. Each must succeed.
---
