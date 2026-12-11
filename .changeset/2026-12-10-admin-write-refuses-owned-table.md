---
"@malloy-publisher/server": minor
---

The admin API refuses a table PUT or a load into a table a materialization build marked as its own

**[breaking] An admin table `PUT` that would replace a table, or a load into one, now answers `409 TABLE_OWNED_ELSEWHERE` when the table carries the ownership mark a database-tier materialization build writes (a `malloy-publisher:table owner=<environment>/<package>` comment):** `detail.owner` is the `<environment>/<package>` that built it, and nothing is written. Before, the write replaced the build's table, and the package then served whatever the caller wrote. The check reads the mark from the catalog, so it holds in any schema and on an admin-only listener (`servingApiEnabled: false`).

**Who is affected:** callers that overwrite or load into a table a build wrote, on a DuckLake catalog. **What to do:** write another table, or drop this one first with the admin API's table `DELETE` (which this check does not refuse), then write it. A `PUT` that creates a table and a write into a table with no mark are unchanged.

**Not covered:** an extract's generation tables carry no mark, so on an admin-only listener nothing protects them; a table whose build could not write its mark (the mark is best-effort); a compaction and a schema `DELETE`, which only `SCHEMA_IS_DESTINATION` refuses. A build that replaces the table in the instant between the check and the write's own transaction is not caught.
