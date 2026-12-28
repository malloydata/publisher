---
section: clients
breaking: yes
situation: A query on an extract, or on a table in a DuckLake database, while the Postgres that holds that database's catalog cannot be reached
before: on an extract, 400 with no `reason` where Postgres went away while the server ran, and 503 `UNAVAILABLE` where the server started while it was away. On a stored table or another table of the database, the same in a package with an extract into that database, and 400 with no `reason` in both cases in any other package. None had a `Retry-After`
after: on an extract, 503 `EXTRACT_CATALOG_UNREADABLE` with `Retry-After: 5` in both cases, also where it answered before. On a stored table or another table of the database, where the server started while Postgres was away: 502 `CONNECTION_FAILED` with no `Retry-After`, or 503 `INPUT_CHECK_PENDING` with `Retry-After: 60`; both ask for a retry. Where Postgres went away while the server ran: the same 502, or the extract's 503 in a package with an extract into that database. The same server answers again, without a restart, once Postgres is back; after a start without it, that can take up to about a minute
action: retry a 503 after its `Retry-After`, and the 502 as for any other database that cannot be reached. Where a client or an alert looks for the 400 or for `UNAVAILABLE` in this case, look for these three reasons
---
