---
"@malloy-publisher/server": minor
---

BREAKING: a request that writes or runs something and has no dry run refuses `?dryRun=true` with a 400

**[breaking] `?dryRun=true` (or any value but `false`) on a request that is not a `GET` answers 400 unless the operation has a dry run.** It was ignored and the real request ran, so a caller that believed it was testing was writing, or deleting. Three operations have one: `POST /api/v0/environments`, `PATCH /api/v0/environments/{environmentName}` and `POST /api/v0/environments/{environmentName}/packages`. The rest now refuse it before doing anything:

- `DELETE` of an environment; `PATCH` and `DELETE` of a package, a `name___version` name included; every write of a package's published versions, manifests and reports; the package's checks.
- Every write of a connection, `POST /api/v0/connections/test`, and the routes that run or describe SQL on one.
- A model's query and compile; starting, stopping and deleting a materialization; dropping materialized tables; the theme's writes.
- The legacy `/api/v0/projects` forms of all of these, its environment create and update and its connection writes included.
- Every write of the admin API.

`dryRun=false` is still accepted, and a `GET` still ignores `dryRun`. MCP is unchanged.

**Who is affected:** a client that sends `dryRun=true` to one of these. **What to do:**

- A request that means to write leaves `dryRun` out.
- To test one connection, use `POST /api/v0/connections/test`, without `dryRun`.
- To check an environment's whole connection list, send it to `PATCH /api/v0/environments/{environmentName}?dryRun=true`. The list replaces the stored one, so send every connection the environment keeps: the same body without `dryRun` deletes each one it leaves out.
