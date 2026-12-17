---
"@malloy-publisher/server": patch
---

An input refusal from a passing warehouse incident no longer sticks

**Who is affected:** standalone servers and hosts with published versions under input contracts (`refuseOnDrift`, on by default). On 0.25.0 a shared role's revoke (Snowflake's "does not exist or not authorized", at the table, schema or database level), a BigQuery "Not found: Dataset", a failed DuckDB extension download, missing credentials, a missing catalog or an httpfs 404 refused every table on the connection as `load-table-missing` or `load-table-unreadable`, and a dbt create-or-replace could refuse its table mid-swap. The refusal stayed after the warehouse recovered, until a host re-check, a reload or a restart.

- Only the database's own word that one table is not there refuses, as `load-table-missing`. A permission denial, a missing schema, dataset, database or catalog, a credential, extension, download or HTTP failure, and a missing column or function are `load-check-incomplete`: the handle keeps its verdict. A read the database denies is no longer reported as `load-table-unreadable`, which remains for a declared contract's type check that fails other than by a missing field or a type mismatch, and for an extract refused with no code of its own.
- A table read as missing is read again about three seconds later and refused only if it is still missing.
- A version refused for a missing table is re-checked on Publisher's own timer, after about two minutes and backing off to every 30 minutes (jittered, at most two at once per environment), and heals with no host action once the table is back. The timer follows only a refusal this server's own check found: a refusal a host's binding record set starts none, since the host owns it. A handle refused by both keeps its timer until the server's check passes, and a host's heal stops it. A re-check that comes back incomplete backs the query-started re-check off the same way.
- A re-check loads the new copy beside the one served and swaps only once it has loaded, so a re-check whose load fails or times out leaves the version served. With no memory headroom for the second copy (RSS at or above the governor's low-water mark) it reloads in place, as before. It never puts a copy back after a memory unload.

No setting, route or field is added. See [docs/inputs.md](docs/inputs.md#4-the-binding-check) and [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md#input-refusals-that-heal-on-their-own-0251).
