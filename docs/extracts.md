# Extracts (in development)

> **Not usable yet.** Publisher binds an extract's readers at load, but nothing builds an extract's
> table yet, so every reader of one fails `EXTRACT_NOT_BUILT`. This page records the rules that
> already hold.

An extract is a copy of a named query's rows in a managed DuckLake database, read in place of the
origin and never answered live:

```malloy
#(extract) into="credible.orders" bytewise=["name"] freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> { select: id, account_id, name, amount }

source: orders is credible.table('orders') extend { measure: revenue is amount.sum() }
```

## Readers are bound at load

`credible.table('orders')` in a package that declares the extract compiles to that package's own
table in the storage destination over `credible`'s catalog, never to `credible`'s `main.orders`
and never to the origin. When the table cannot answer, the query fails with a 409:
`EXTRACT_NOT_BUILT`, `EXTRACT_REFUSED` (refused when the package loaded; the message says why) or
`EXTRACT_EXPIRED` (older than `freshness.max=`). A package reads only its own extracts; `.sql()`
and `sql_*` are refused on a connection a package extracts into.

## An extract's age

An extract's age is the first of:

1. the host's manifest entry for its table: `dataAsOf`, else `builtAt`; and `freshnessMaxSeconds`,
   which, when present, replaces the annotation's `freshness.max=`;
2. the table's own comment, which its build writes in the transaction that creates it:
   `{"publisherExtract":{"builtAt":"<ISO 8601>"}}`. A comment outlives the catalog's snapshot
   expiry;
3. the catalog snapshot that created the table, while the catalog keeps it.

With `freshness.max=` set and no age readable at all, the query fails `EXTRACT_EXPIRED` rather than
serve data of unknown age. With no `freshness.max=`, the last good table serves however old.

## What an extract query may read

Every table an extract query, and every source it reads, names must be named with its schema:
`pg.table('public.orders')`, not `pg.table('orders')`. A bare name resolves through the session (a
Postgres `search_path` or `$user` schema, a DuckDB `USE`), which an extract's table name does not
cover, so two connections that read different tables would share one name. A bare name is refused
at load:

> `extract-table-unqualified`: `<query> reads <connection>.table('<name>'), which does not name its
> schema: … Fix: name the table with its schema, as <connection>.table('<schema>.<name>')`

`.sql()` (and `.virtual()`) sources are refused the same way (`extract-sql-source`), since their
tables are not visible to the name. A connection the package extracts into is exempt: it places a
bare name in its own catalog's `main`.

## The table's name

Each extract's table is `<target>__x<hash>`. The hash covers the extract query's text and the
text of every definition it reads, its `into=` target, the environment and package, and the
identity of each connection it reads. It does not cover the package version (a new version with
the same query reuses the table) or the SQL Malloy emits (an upgrade does not rename it).

A connection's identity is the dataset it reaches, the same fields Credible's
`ConnectionConfigFingerprinter` reads, computed per connection (never the host's stamped
`fingerprint`, which covers a whole project's connections, so any edit would rename every extract):

| Connection | Identity | Refused when |
|---|---|---|
| Snowflake | account, database, schema | no account or database |
| BigQuery | the data project: `defaultProjectId`, else the service account key's `project_id` | neither, as with application default credentials |
| Postgres | host, port, database (from a connection string, its credentials and parameters dropped) | no host or database |
| Trino | server, port, catalog, schema | no server or catalog |
| Databricks | host, default catalog, default schema | no host |
| MySQL | host, port, database | no host |
| SQL Server | server and port, or instance; database | no server or database |
| DuckLake | data path, metadata schema, the catalog database's host, port and name | a catalog that is not a Postgres database |
| DuckDB | its name; each attachment's target, configured or `ATTACH`ed in `setupSQL` (credentials dropped); the database a `USE` selects | never |
| MotherDuck | none: its database is named per organization, and only the token knows the organization | always |
| Publisher | the remote connection's URI, credentials dropped | never |
| Other | its whole configuration, every secret field and URL credential dropped (logged once) | never |

A refused connection fails the extract's readers to compile with `extract-origin-identity`, naming
the field to set, and so does a connection that does not resolve: a name is never computed over a
missing identity.

Never a password, key, token or SAS, so rotating a credential keeps the table. Never the principal
(user, role, service account): **an extract holds what the principal that built it could see**,
and the next build writes what a new principal sees, under the same name; row visibility per
caller is the reader's gates' business. Not compute or billing (a warehouse, a billing project, a
BigQuery location), and not `setupSQL` beyond DuckDB's `ATTACH` and `USE`, since it can carry a
secret. Pointing a connection at another host, database or project renames the table, and the next
build writes a new one. Editing another connection does not.

## Operator constraints

- A destination must build into its own `destinationSchema`, never `main` or a schema the managed
  connection lists in `readableSchemas`: a package's extracts would then be readable through the
  plain connection, by every package.
- Isolation between packages rests on scope checks, not on the names, which are computable. Any
  other connection that reaches the same catalog with the destination schema readable (another
  environment's managed connection listing `extracts` in `readableSchemas`, an unmanaged DuckLake
  connection over the catalog) reads every package's extracts, ungated. Never configure one.
