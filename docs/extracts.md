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
`EXTRACT_EXPIRED` (older than `freshness.max=`; with no `freshness.max` the last good table
serves). The destination must build into its own `destinationSchema`, never `main` or a schema the
managed connection reads. A package reads only its own extracts; `.sql()` and `sql_*` are refused
on a connection a package extracts into.

## Every surface fails closed

A reader of an extract answers from the extract's table or fails; nothing serves it from the
origin or from the managed database's own table of the target's name:

- **Raw SQL and introspection.** At package scope (`/packages/{pkg}/connections/{conn}/…`, and
  the MCP `search_database_schema` tool given a package), raw SQL (`sqlQuery`, `sqlSource`,
  `sqlTemporaryTable`) on a connection the package extracts into is refused with
  `extract-raw-sql`, whatever it names: an extract is read only through the package's models,
  and a view or a table function could reach a target's rows under another name. A declared
  target is not one of that connection's tables there: a listing leaves it out, and a read of its
  columns, collations or stats is refused with `extract-target-introspection`. The environment's
  own routes (`/connections/{conn}/…`) read the database as it is, under no package's name.
- **`storage=` builds.** A `storage=` build reads its source through the environment's
  connection, not the package's binding, so a source on a connection its package extracts into
  is never built there (refused alone, `storage_source_unsupported`); it answers from the
  package's model.
- **Stored readers.** A stored source over a reader fails the publish and the load with
  `extract-reader-stored`, naming each: `#(materialize)` (with or without `storage=`), a v1
  `#@ persist` source, a `#(rollup)` or `#@ preaggregate` of a reader, and a persisted view or
  named query that reads one, whether it reads the reader directly, through a join or as the
  source it is built over. An extract's table is the only answer its readers get; a second stored
  copy would answer past the extract's own freshness, and answer live when it is missing.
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
serves it with a live fallback. Publisher emits it: every surface above fails an extract's
readers closed. Absent means false. No plan entry is an extract's until Publisher builds them.

## The table's name

Each extract's table is `<target>__x<hash>`. The hash covers the extract query's text and the
text of every definition it reads, its `into=` target, the environment and package, and the
identity of each connection it reads. It does not cover the package version (a new version with
the same query reuses the table) or the SQL Malloy emits (an upgrade does not rename it).

A connection's identity is the dataset it reaches, the same fields Credible's connection
fingerprinter reads:

| Connection | Identity |
|---|---|
| Snowflake | account, database, schema |
| BigQuery | the data project: `defaultProjectId`, else the key's `project_id` |
| Postgres | host, port, database (from a connection string, its credentials and parameters dropped) |
| Trino | server, port, catalog, schema |
| Databricks | host, default catalog, default schema |
| MySQL | host, port, database |
| SQL Server | server and port, or instance; database |
| MotherDuck | database |
| DuckLake | data path, metadata schema, the catalog database's host, port and name |
| DuckDB | its name, and each attachment's identity (an Azure attachment's host, container and path, its SAS dropped) |
| Other | its whole configuration, every secret field dropped |

Never a password, key, token or SAS, so rotating a credential keeps the table. Never the principal
(user, role, service account): **an extract holds what the principal that built it could see**,
and the next build writes what a new principal sees, under the same name; row visibility per
caller is the reader's gates' business. Not compute or billing (a warehouse, a billing project, a
BigQuery location), and not `setupSQL`, which can carry a secret. Pointing a connection at another
host, database or project renames the table, and the next build writes a new one.
