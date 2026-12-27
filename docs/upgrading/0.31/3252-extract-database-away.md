---
section: clients
breaking: yes
situation: A query on an extract while its managed database cannot be reached
before: 400 with no `reason` where the database went away while the server ran, and 503 `UNAVAILABLE` where the server started while it was away, both with no `Retry-After`
after: 503 `EXTRACT_CATALOG_UNREADABLE` with `Retry-After: 5` in both cases, also for an extract that answered before. As before, the same server answers again, without a restart, once the database is back
action: retry the 503 after its `Retry-After`. Where a client or an alert looks for the 400 or for `UNAVAILABLE` in this case, look for `EXTRACT_CATALOG_UNREADABLE`
---
