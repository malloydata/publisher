<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act:

3. [API clients and hosts](#3-api-clients-and-hosts): statuses, query answers and response fields.
4. [Check before you upgrade](#4-check-before-you-upgrade).

## 3. API clients and hosts

### HTTP statuses and query answers

| Request | 0.26.x | 0.27.0 | What to do |
| --- | --- | --- | --- |
| Query text over a named query the model exports, on a package with a surface: a source it derives (`source: mine is top_customers extend { … }`), or a run further (`run: top_customers -> { … }`) | `404`, `Query target is not queryable.`, though running the named query by name was admitted. A run further answered the `404` only when the source behind the query was hidden | **Breaking:** on the surface, as running the query by name is, whether the source behind the query is exported or hidden. That source's gates still apply through the derivation: `#(authorize)` denies a caller it does not admit, `#(access_filter)` scopes the rows by the caller's givens, a missing given is denied. A derivation whose output drops the field an `#(access_filter)` reads is a `403`, never unfiltered rows. A refinement of the query's own stage (`top_customers + { … }`) over a hidden source stays a `404` (#1161) | Nothing, unless a client or test relied on the `404` |
| SQL sent through a connection route (SQL query, temporary table, SQL source, table) that Postgres or Snowflake refuses over the rows it read: a bad cast, a division by zero, a number or date out of range, a scalar subquery with more than one row, a Postgres statement too complex to run (SQLSTATE `22P02`, `22018`, `22012`, `22003`, `22007`, `22008`, `21000`, `54001`) | `502` `Upstream connection error.` | **Breaking:** `400` with the database's message, which can quote the value a cast refused; the access record keeps the generic text (#1405). Postgres `0A000`, and Snowflake's `42000` and `22000`, are unchanged | Treat it as the statement's fault: fix the model or the SQL, and do not retry it |

### Response fields

| Field | 0.26.x | 0.27.0 | What to do |
| --- | --- | --- | --- |
| `warnings` of a package (`GET …/packages/{pkg}`) whose version was published from a GitHub `/tree/<ref>` location whose ref is no branch or tag of the repository | Nothing; the version was served from the default branch, and only the server log warned | A `warnings` entry with code `location-ref-not-found`, on every load of the version (#2225) | Name a branch or a tag in the location, or drop the `/tree/` segment |
| `gitRef` of a version (`GET …/versions`) published from a GitHub `/tree/<ref>` location | Always `null` (reserved) | The branch or tag it was cloned at: the ref named, or the default branch it fell back to. Still `null` for any other location, and for a version published before 0.27.0 (#2225) | Nothing |

## 4. Check before you upgrade

- If a client or test expects `404` `Query target is not queryable.` for query text that derives
  from, or runs further, a named query the model exports, expect the query to run under the gates
  of the source behind it, or a `403` from one of them (#1161).
- If a client or a router retries, or pages on, a connection route's `502` for SQL that Postgres or
  Snowflake refused over its data (a bad cast, a division by zero), expect a `400` instead (#1405).
