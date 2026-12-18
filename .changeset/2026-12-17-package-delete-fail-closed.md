---
"@malloy-publisher/server": minor
---

BREAKING: a package delete drops its warehouse tables before it answers, and fails closed

**[breaking] `DELETE …/packages/{pkg}` is synchronous with the warehouse (SD-N7, SD-A7).** Before anything of the package is removed, the delete drops every table its auto-runs built: of every version and of its unversioned slot, under `scope: "version"` and `scope: "package"` alike. A table a host built (an orchestrated run's, or one a registered build manifest names) is left. In 0.26.x a versioned package's delete answered first and reclaimed each version's own tables in the background, best-effort, and never dropped its `scope: "package"` tables; an unversioned package's delete dropped none of its tables, leaving them in the warehouse with nothing naming them.

**The delete fails closed.** If a build of the package is still running, a table cannot be dropped, or whether another package has marked it since cannot be read, the request answers 503 `DELETE_INCOMPLETE` and the package stays: its rows, versions, files and loaded copies. The run that owes a table keeps naming it, so sending the delete again drops only what is still owed and then removes the package. A version that was fully reclaimed before the failure serves live until it is built again. A table no retry could reach does not hold the delete: one on a connection or in a storage destination no longer configured is left, with a warning naming the table and `connection_missing` or `destination_missing` (only a delete leaves it; an archive's or a version delete's reclaim keeps it owed, in case the connection comes back), and one whose dataset or schema is definitively gone counts as dropped. Any other failure, a transient one included, fails the delete.

**Who is affected:** clients and orchestrators that delete packages (the delete now takes as long as its drops, and can answer 503 `DELETE_INCOMPLETE`, which is retryable), and operators whose warehouse user cannot drop what it built. See [docs/upgrading-to-0.27.md](../docs/upgrading-to-0.27.md#2-api-clients-and-hosts).
