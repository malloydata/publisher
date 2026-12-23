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
query that was running during the edit is answered the same way. An edit that leaves the connection
pointing at the same place, such as a rotated credential, takes nothing out of use.

What to check: if you edited a connection this way while packages were being queried, results
answered from a stored table (`servedFrom: "database"`) between the edit and the end of the plan's
refresh may have come from the wrong table. Run those queries again. Nothing stored by Publisher needs
repair. An edit to `setupSQL` alone behaves as before: see
[docs/connections.md](docs/connections.md).
