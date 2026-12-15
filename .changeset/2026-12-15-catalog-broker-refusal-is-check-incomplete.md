---
"@malloy-publisher/server": patch
---

A catalog read this server had no free database session for is a check that did not finish, never a refusal (0.25.5)

**Who is affected:** hosts and operators whose packages read a Postgres or SQL Server database that is busy while they load, publish or bind (several loads reading one database's catalog at once).

- **[fix] A stored source is not refused because the catalog read of its upstream table found no free session.** When the session broker turned the read away (`CONNECTION_POOL_EXHAUSTED`, for example a full `metadata` lane), the load refused the source `upstream_unread` though the table exists, and a host recorded the refusal and never built it. The read is now retried until the load's deadline. A table read before keeps its last reading. One with no earlier reading leaves the source, and any source built over it, out of the plan unrefused, listed in `omittedSources` with the new reason `upstream_check_incomplete`, and Publisher re-checks the version on its timer until a read plans it. **What to do:** a host treats `upstream_check_incomplete` as "not planned yet", keeping what it holds, as for any `omittedSources` entry.
- **[fix] A freshly built table is not moved to live because the bind found no free session to read its columns.** A bind whose read of a bound table's column types or collations the session broker turned away left the table out ("Could not read a database table's column types at bind; its sources answer live"). The read is retried within its bound or the load's deadline; still turned away, the table stays bound on the column contract its build recorded and is read again by the bind's retry. **What to do:** nothing.

`publisher_materialization_plan_omitted_total{reason}` and `publisher_materialization_plan_findings_total{code}` gain `upstream_check_incomplete`. No setting or route is added. See [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md#catalog-reads-this-server-had-no-session-for-0255).

Covers #2591
