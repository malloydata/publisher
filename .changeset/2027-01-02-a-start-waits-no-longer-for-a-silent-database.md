---
"@malloy-publisher/server": patch
---

A start no longer waits without end for a database that does not answer

When a server starts, it may have to make a version's compiled model again, for example at the first start after an upgrade. For a package with an `#(extract)` into a managed DuckLake database, it opens that database first. If the database's Postgres catalog accepted the connection but never answered, the server waited without end: it did not become ready, and no package answered.

The start now waits about 30 seconds for such a database, once for all packages of an environment that use it, and then goes on. With more than one managed database it can take about 30 seconds for each. The server becomes ready, and packages that use no managed database answer. A package that needs the silent database answers 503, and `GET /api/v0/status` names it and the connection in `loadErrors`.

**What stays:** while a managed database is silent on a server that has just started, packages over your other managed databases can answer 503 too, and the message then names their own connection, although that database is healthy.

**What to do:**

- Bring the silent database back, then reload the packages that `loadErrors` names, those over the healthy databases too. A reload tries at once. A query also starts a try, but only after a wait that is one minute at first and doubles with each failed try, up to a day.
- If a package still says that its connection cannot be opened after that reload, restart the server. A session that the database never closed can keep the connection from opening again.
