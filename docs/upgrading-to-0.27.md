<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27.0

0.27.0 is a breaking minor. This guide lists every change by who has to act:

1. [0.27.0](#1-0270): each change, by who sees it.
2. [Check before you upgrade](#2-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. 0.27.0

### Package authors in 0.27.0

| Written                                                                                                                                               | 0.26.x                                                                                       | 0.27.0                                                                                                                                                                                                                                                                                                                                                                                                             | What to do                                                                                                                        |
| ----------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------- |
| A query whose text declares a source over a named query the model exports (`source: mine is top_customers extend { … }`), on a package with a surface | `404`, `Query target is not queryable.`, though running the named query by name was admitted | **Breaking:** on the surface, as running the query by name is. Every gate on the source behind the query still applies: with that source exported too, `#(authorize)` and `#(access_filter)` read the caller's givens as for the source itself. With it hidden, in a model that carries any gate, a `403` (the gate cannot land through the derivation, so the query is denied, never answered unfiltered) (#1161) | Nothing, unless a client or test relied on the `404`. To serve a gated, hidden source through a derivation, export the source too |

### API clients and hosts in 0.27.0

| Request                                                                                                                                                                                                                                                                                                                                                                          | 0.26.x                                                                     | 0.27.0                                                                                                                                                                           | What to do                                                                       |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `GET …/packages/{pkg}` of a version published from a GitHub `/tree/<ref>` location whose ref is no branch or tag of the repository                                                                                                                                                                                                                                               | Served from the default branch; the server log warned, the package did not | Also a `warnings` entry with code `location-ref-not-found`, on every load of the version (#2225)                                                                                 | Name a branch or a tag in the location, or drop the `/tree/` segment             |
| SQL sent through a connection route (SQL query, temporary table, SQL source, table) that Postgres or Snowflake refuses over the rows it read: a bad cast, a division by zero, a number or date out of range, a scalar subquery with more than one row, a Postgres statement too complex to run (SQLSTATE `22P02`, `22018`, `22012`, `22003`, `22007`, `22008`, `21000`, `54001`) | `502` `Upstream connection error.`                                         | **Breaking:** `400` with the database's message, which can quote the value a cast refused (#1405). Postgres `0A000`, and Snowflake's `42000` and `22000`, are unchanged          | Treat it as the statement's fault: fix the model or the SQL, and do not retry it |
| `gitRef` of a version (`GET …/versions`) published from a GitHub `/tree/<ref>` location                                                                                                                                                                                                                                                                                          | Always `null` (reserved)                                                   | The branch or tag it was cloned at: the ref named, or the default branch it fell back to. Still `null` for any other location, and for a version published before 0.27.0 (#2225) | Nothing                                                                          |

## 2. Check before you upgrade

1. If a client or test expects `404` `Query target is not queryable.` for a source its text
   derives from an exported named query, expect the query to run, or a `403` when a gate on a
   hidden source behind the query cannot be applied (#1161).
2. If a client or a router retries, or pages on, a connection route's `502` for SQL that Postgres or
   Snowflake refused over its data (a bad cast, a division by zero), expect a `400` instead (#1405).
