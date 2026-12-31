---
section: clients
breaking: yes
situation: A client that sends `?dryRun=true` (or any value but `false`) to a request that is not a `GET` and has no dry run: any write but the three named here, a connection test, a query or compile, a legacy `/api/v0/projects` write, an admin API write
before: `dryRun` is ignored and the real request runs
after: the request answers 400 and does nothing. Only `POST /api/v0/environments`, `PATCH /api/v0/environments/{environmentName}` and `POST /api/v0/environments/{environmentName}/packages` take it
action: leave `dryRun` out of a request that means to write. To test one connection, use `POST /api/v0/connections/test`. To check an environment's connections, send the whole list to `PATCH /api/v0/environments/{environmentName}?dryRun=true`: the list replaces the stored one, so the real write deletes each connection it leaves out
check: Search your clients for `dryRun`, and check that each one goes to one of the three requests that take it.
---
