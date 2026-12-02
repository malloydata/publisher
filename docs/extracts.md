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

`freshness.max=` comes from the declaration alone, and has no default: with none, the last good
table serves however old. An extract's age is the first of:

1. the host's manifest entry for its table: its `dataAsOf`;
2. the table's own comment, which its build writes in the transaction that creates it:
   `{"publisherExtract":{"builtAt":"<ISO 8601>"}}`. A comment outlives the catalog's snapshot
   expiry;
3. the catalog snapshot that created the table, while the catalog keeps it.

With `freshness.max=` set and no age readable at all, the query fails `EXTRACT_EXPIRED` rather than
serve data of unknown age. The 409's `extract` names the target, the extract query and its file;
with `EXTRACT_REFUSED`, the refusing finding's code (`findingCode`); with `EXTRACT_EXPIRED`, the
`freshness.max` in force (`freshnessMaxSeconds`) and, when known, `builtAt`.

## What an extract query may read

Every table an extract query, and every source it reads, names must be named in full for its
connection: its schema on Postgres and most warehouses, its project on BigQuery, its database and
schema on Snowflake; a file by URL or absolute path. A bare name resolves through the session (a
Postgres `search_path` or `$user` schema, a DuckDB `USE` or `file_search_path`, a working
directory), which an extract's table name does not cover, so two connections that read different
tables would share one name. The extract's readers fail to compile with:

> `extract-table-unqualified`: `<q> reads <table> on <conn> without naming its <part>: an
> extract's table name hashes the dataset <conn> reaches, never a default schema or search path, so
> name the table in full, as <conn>.table('<qualified>')`

`.sql()` and `.virtual()` sources fail the load (`extract-raw-sql`): their tables are not visible to
the name. A connection the package extracts into is exempt: it places a bare name in its own
catalog's `main`.

## The extract query runs only in its build

Only the extract's build runs the extract query. A query rooted at it, whether REST `queryName`
naming it (as a data app names it), an ad-hoc `run: orders_extract -> …`, a report's tile, a
notebook's cell, MCP `execute_query`, or a selective import's rename of it, is refused with a 400
`EXTRACT_QUERY_NOT_RUNNABLE` (the error body carries `extract`), never run against the origin.
It is permanent and not retried. Read the extract through its target's `.table()` instead. (A
definition in the model that reads the extract query fails the load, `extract-query-referenced`.)

## Every surface fails closed

A reader of an extract answers from the extract's table or fails; nothing serves it from the
origin or from the managed database's own table of the target's name:

- **Raw SQL and introspection.** At package scope (`/packages/{pkg}/connections/{conn}/…`, and
  the MCP `search_database_schema` tool given a package), raw SQL (`sqlQuery`, `sqlSource`,
  `sqlTemporaryTable`) on a connection the package extracts into is refused, 400 `reason`
  `EXTRACT_SQL_REFUSED` (`extract-raw-sql`), whatever it names: an extract is read only through the package's models,
  and a view or a table function could reach a target's rows under another name. A declared
  target is not one of that connection's tables there: a listing leaves it out, and a read of its
  columns, collations or stats is refused, 400 `reason` `EXTRACT_TARGET_REFUSED`
  (`extract-target-introspection`). Neither is retried. The environment's
  own routes (`/connections/{conn}/…`) read the database as it is, under no package's name.
- **`storage=` builds.** A `storage=` build reads its source through the environment's
  connection, not the package's binding, so a source on a connection its package extracts into
  is never built there (refused alone, `storage_source_unsupported`); it answers from the
  package's model.
- **Stored readers.** A stored table over a reader fails the publish and the load, a declaration
  finding: `<file>:<line>: [extract-reader-stored] <name> stores a table over <reader>, which
  reads the extract into <target>: an extract's refresh would not rebuild it. Read <reader> live,
  or store over the extract query's own source`, `<name>` as its author wrote it. A stored source
  (`#(materialize)` with or without `storage=`, a v1 `#@ persist` source, a `#(rollup)` or
  `#@ preaggregate`) is read whole: its own table, every join, the source it is built over, a
  rollup's join basis. A persisted view or named query is read by its own build SQL alone, so one
  whose source joins a reader it never uses loads.
- **The served copy.** A served copy rewrites a managed connection's `.table()` paths to the
  storage destination's name for them; a declared target's name is never rewritten (the copy
  leaves out what reads it, which answers from the package's model instead), so a stored source
  in the same file as a reader never reads `main.<target>`. Binding the copy to the extract's
  table instead was not chosen: it would read the table without the bound connection's
  per-statement check, which is what fails a missing, refused or expired table. The same holds
  for a rollup's join basis, and with stored readers refused at load neither can reach a reader.

## The `neverLive` marker

`neverLive: true` on a build plan's `PersistSourcePlan` or `refusedSources[]` entry tells a host
that the entry's table is an extract's, the only answer its readers get, so it never plans or
serves it with a live fallback. Absent means false. Every surface above fails an extract's
readers closed, so Publisher marks an extract's entry; but no plan entry is an extract's until
phase 3 builds extracts, so no release emits it yet.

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
| DuckDB | its name; each attachment's target, configured or `ATTACH`ed in `setupSQL` (credentials dropped, a local path named relative to the environment's root so every replica names it alike); the database a `USE` selects | a `SET` in `setupSQL` outside a short list known not to change what a name reads (`threads`, `memory_limit`, `temp_directory` and the like) |
| MotherDuck | none: its database is named per organization, and only the token knows the organization | always |
| Publisher | the remote connection's URI, credentials dropped | never |
| Other | its whole configuration, every secret field and URL credential dropped (logged once) | never |

A refused connection fails the extract's readers to compile, and so does a connection that does not
resolve: a name is never computed over a missing identity.

> `extract-connection-identity-incomplete`: `<q> reads <conn>, whose configuration does not say
> which dataset it reaches (<missing fields>): an extract's table name hashes that, so set <missing
> fields> on <conn>`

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
