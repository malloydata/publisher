---
"@malloy-publisher/server": patch
---

A connection edit takes that connection's stored tables out of use at once

After an edit that points a connection somewhere else (another host, database or attached database
name), a query could still read a stored table through the edited connection until the package's
build plan had been made again. If the newly configured database held a table of the same name with
fitting columns, the query answered from that table.

Now the edit takes every stored table on that connection (`#(materialize)` sources, views and
queries, and rollups) out of use before the edited connection answers a query. Until a new plan
confirms a table or a build makes a new one, its source answers live, or, with
`freshness.fallback="refuse"`, answers 409 `SOURCE_REFUSED` with code `load-table-withdrawn`. A
query that was running during the edit is answered the same way, and so is one on a package version
that was still loading, being published or being bound when the edit landed. An edit that leaves the
connection pointing at the same place, such as a rotated credential, takes nothing out of use. (One
exception: a password inside a Postgres `host=… password=…` connection string cannot be told apart,
so rotating it takes the tables out of use until the new plan.)

A materialization run that such an edit overtakes now fails, saying so, and records none of the
tables it built, since it may have read either database. Run it again.

What to check: if you edited a connection this way while packages were being served, results answered
from a stored table (`servedFrom: "database"`) between the edit and the end of the plan's refresh
may have come from the wrong table. For a version that was loading or being bound during the edit,
that lasted until it was next loaded, or its connection was next edited. Run those queries again. If
a materialization run was in progress during the edit, its tables and extracts may hold rows from
either database: run a full build. An edit to `setupSQL` alone behaves as before: see
[docs/connections.md](docs/connections.md).
