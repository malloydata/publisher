---
"@malloy-publisher/server": minor
---

The admin API refuses a table PUT or a load into a table a materialization build marked as its own

**[breaking] An admin table `PUT` that would replace a table, or a load into one, now answers `409 TABLE_OWNED_ELSEWHERE` when the table carries the ownership mark a database-tier materialization build writes (a `malloy-publisher:table owner=<environment>/<package>` comment):** nothing is written, and the error has no `detail`; its message names the package that built the table, which the serving API's refusal of the same name does not, because the admin API is the operator's surface. Before, the write replaced the build's table, and the package then served whatever the caller wrote. The check reads the mark from the catalog, so it holds in any schema and on an admin-only listener (`servingApiEnabled: false`).

**Who is affected:** callers that overwrite or load into a table a build wrote, on a DuckLake catalog. **What to do:** write another table. To drop the build's table, use the package's drop route on the serving API (`DELETE /api/v0/environments/{env}/packages/{pkg}/connections/{connectionName}/materializedTables/{physicalTableName}`), which checks whether the package still serves it; the admin API's table `DELETE` does not, so a `DELETE` followed by a write leaves the package serving the new rows. A `PUT` that creates a table and a write into a table with no mark are unchanged.

**Not covered:** an extract's generation tables carry no mark, so on an admin-only listener nothing protects them; a table whose build could not write its mark (the mark is best-effort); a compaction and a schema `DELETE`, which only `SCHEMA_IS_DESTINATION` refuses. The check is not atomic with the write, in two ways. It is its own query before the write's DuckLake transaction begins, with the session's setup (attach, settings, lockdown) between them, so a build that replaces the table in that window is overwritten. And a build writes its mark after it commits its table, best-effort, so a write in that unmarked stretch passes, and the build's late mark then names the written table as the package's.
