---
section: clients
breaking: yes
situation: `GET /environments`, `GET /environments/{env}`, `GET …/packages`, the replies of `POST` and `PATCH /environments`, and MCP `list_packages`
before: each package carries its metadata when it is loaded and little else when it is not, with `status`; a package that does not compile is left out, or, in `list_packages`, has `error` or `stale`
after: each package is one short entry from the database, whatever is loaded: `name`, `resource`, `versionId`, `latestVersion`, `description`, `location`, `lastCompile` and `lastReadFailure` (`name`, `description`, `lastCompile` and `lastReadFailure` in `list_packages`); a package that does not compile is listed, with `lastCompile.result` `failed`, and one whose database could not be read is listed with `lastReadFailure`; the reply of `DELETE /environments/{env}` lists no packages, since their rows are gone
action: read `GET …/packages/{pkg}` for the full metadata, `GET /status` for what is in memory, and `lastCompile` for whether it compiled; a package with `lastReadFailure` and no `lastCompile` has no compile result to go by
check: Find clients that read a package field the short entry does not have, such as `status`, from an environment or a package list, or that take a listed package for one that compiles.
rollback: Migration `package_list_columns` only adds columns and a table, which 0.29.x ignores. A package whose first publish failed is not listed there.
---
