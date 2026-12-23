---
"@malloy-publisher/server": minor
---

Package lists return one short entry per package, from the database

**[breaking] `GET /environments`, `GET /environments/{env}`, `GET …/packages` and the replies of `POST` and `PATCH /environments` list each package with `name`, `resource`, `versionId`, `latestVersion`, `description`, `location` and the new `lastCompile` only.** Each list is read from the database, so it is the same whether or not a package is loaded, and the `GET`s load none. `lastCompile` says how the last compile ended (`result` `succeeded` or `failed`, `finishedAt`, and on a failure `error` with `message` and `codes`), and is absent while there is no result. A package that does not compile is now listed, one whose first publish failed included; before, it was left out. MCP `list_packages` returns `lastCompile` in place of `error`, `stale` and `loading`, and `get_context`'s package listing no longer marks a stale or loading package. **What to do:** read `GET …/packages/{pkg}` for a package's other fields, `GET /status` (or `get_status`) for what is loaded, loading or stale, and check `lastCompile` before treating a listed package as usable.
