---
"@malloy-publisher/server": patch
---

Raw SQL reads extracts as it reads stored tables, on a connection a package extracts into too

**Extracts and stored tables follow one rule: a connection reads Publisher's own tables as it reads any other.** Publisher hides none of its own tables, stored or extracts, from raw SQL or a table listing; who may call those routes is the gateway's job ([security posture](https://github.com/malloydata/publisher/blob/main/docs/security-posture.md#operating-model-a-microservice-behind-your-gateway)).

- **Package-scoped raw-SQL routes** (`sqlQuery`, `sqlSource`, `sqlTemporaryTable`) on a connection the package extracts into no longer answer 400 `EXTRACT_SQL_REFUSED`. They answer as the environment-scoped routes do: `main.<target>` there is the database's own table, never the extract.
- **A `.sql()` source or `sql_*` expression** on that connection no longer fails the load (`extract-raw-sql` is gone). A `.sql()` source's tables move to the storage destination as a `.table()` path's do; one naming a declared target is refused at compile, since a target is read through its `.table()`. An extract whose own query reads that connection through `.sql()` is refused alone, as a DuckLake read outside a chain (`extract-origin-unsupported`).
- **A model query's statement** on that connection is no longer refused for reading another package's extract. It is held to the schemas the managed connection reads (`main`, `readableSchemas`, the extract schema); a read past that fails 400 with reason `BAD_REQUEST`. A `WITH` name is read as DuckDB binds it: a CTE's body never sees a later CTE, so such a name is checked as a table.
- **New load warning `physical-table-read-by-name`.** A model that reads a table Publisher wrote, a stored table (`#(materialize)`, `#@ persist`, `#(rollup)`) or an extract, by its physical name loads, with this warning: the name changes when the table is rebuilt, and reclaiming drops the old one.
- **A managed connection reads the extract schema.** Raw SQL, the table routes and listings on a `managed` DuckLake connection reach the `destinationSchema` of each storage destination over its catalog, beside `main` and `readableSchemas`, read-only (one SELECT; no write), so anyone who may query the database can read an extract for debugging, as a stored table. Its storage secret is scoped to that schema's files too. A `readableSchemas` entry naming that schema is still refused, as redundant.
- `EXTRACT_TARGET_REFUSED` (`extract-target-introspection`) is unchanged: at package scope a declared target's name in `main` is not the extract.
- `EXTRACT_SQL_REFUSED` stays in both API specs' error reasons, documented as no longer returned, so a client generated against it keeps compiling. A later breaking release removes it. The `publisher_extract_refusals_total` metric no longer has a `sql` reason.

**What to do:** nothing, unless a client branched on `EXTRACT_SQL_REFUSED`; it no longer arrives. If the raw-SQL routes must stay closed for some callers, block them at the gateway. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#readers-are-bound-at-load).
