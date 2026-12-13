<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 is a breaking minor: `#@ persist` on a source is read as `#(materialize)`, some
materialization values change, a few package shapes build, refuse or fail the load differently, and
Postgres and SQL Server sessions are budgeted per database, with new statuses and settings.
This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, materialization values and response fields.
3. [Operators](#3-operators): configuration that fails at load, the admin listener, materialization
   metrics and rebuilds, the memory governor, input contracts, and Postgres and SQL Server
   sessions.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below has merged to `main` and ships in 0.25.0. This guide is filled in as changes
merge, so a section with no rows is not yet a statement that nothing changed there: until the
release, the [Next release](https://github.com/malloydata/publisher/issues/2227) issue's notes are
the full list. Each row cites the pull request that made it: #2363, #2395, #2452, #2459, #2461, #2468, #2482, #2485, #2486, #2493; and, since 0.24.0, #2472
(released in 0.24.1).

## 1. Package authors (models)

Nothing that loads on 0.24.x fails the load on 0.25.0, except two cases (see the `#@ persist` table
below): two `#@ persist` sources that write one `name=` on a connection, which 0.24.x already refused
at publish; and a source under a dot-directory (`.shared/…`) that a model reaches, written with both
`#@ persist` and `#(materialize)`, which now fails the load (`materialize-invalid`) as the same
declaration in a model's own file always did. Remove one of the two annotations before upgrading.

### `#@ persist` on a source is `#(materialize)` (#2395)

A `#@ persist` on a source, bare or keyed, is read as the `#(materialize)` line it means, and every
`#(materialize)` rule applies to it. A `storage=` declaration is the exception: it is rewritten at
load into an extract, answered only from its copy, as on 0.24.x. A keyed line still warns `deprecated-persist-keys` and does not
fail the load. `#@ persist` on a view or a named query is unchanged.
[materialization-migration.md](materialization-migration.md#upgrading-to-0250-persist-on-a-source-is-materialize)
has the detail.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A query-shaped `#@ persist` source | Built by the persist leg | Built by the `#(materialize)` leg, at the same content address: nothing rebuilds. One exception: when a model's `#@ persist` sources cannot be planned for the name fold, a source sharing a build with a refused one may move address and rebuild once, logged and counted as `fold_siblings_unplanned` | Nothing. Moving the line to `#(materialize)` rebuilds it once |
| A table-shaped `#@ persist` source (a filtered pass-through, a table with added fields, a source with a reference join) | Failed the load, `persist-not-materializable` | Builds | Nothing; remove the annotation if you did not want a table. To store a join's columns, write `#(materialize) inline=[…]`: `#@ persist inline=` still fails the load (`persist-unknown-key`) |
| A `#@ persist` source whose `#@ persist` extension inherits its given-reading `where:`, when the two do not write two different `name=`s: both bare, a keyed source with a bare extension, or one `name=` on both | Both refused, `inherited_where_with_given` | The source builds, its `where:` applied at read; the extension is still refused | Nothing |
| One bare `#@ persist` statement declaring a source and an extension that inherits its given-reading `where:` | The extension planned at the source's address, served from its table | The extension is refused (`inherited_where_with_given`, `materialize-not-built`) and answered live, with the same answers; the source keeps its address | Nothing; or give the extension its own declaration without the inherited `where:` |
| A source under a dot-directory (`.shared/…`) that a model reaches, written with both `#@ persist` and `#(materialize)` | Loaded with no finding | **Stricter:** fails the load (`materialize-invalid`), as the same declaration in a model's own file always did | Declare one or the other |
| Two `#@ persist` sources writing one `name=` on a connection | Refused at publish | Refused at load, `materialization-table-collision` | Give each source its own `name=` |
| A refusal of a `#@ persist` source (a given or gate in the build, `.sql()`, `@env.`, an empty `storage=`, a reserved `name=`) | `persist-not-built`, `persist-invalid` | `materialize-not-built`, `materialize-invalid`, same outcome | Nothing |
| A `#(rollup)` on a gated extension of a stored source that only inherits | Refused, `upstream_table_unusable` | Planned over the base's table, gate applied at read | Nothing |
| A query-shaped source whose own statement refines `#@ persist` sources inline (`pc is pb extend { join_one: pa … } -> { … }`) | Built over the `#@ persist` sources' tables | Recomputed from the warehouse, one rule with `#(materialize)`: it does not read the `#@ persist` sources' tables. That costs more compute, and its stored rows can differ from those tables' snapshot when the warehouse has changed since they were built. A query reads a `#@ persist` source's table only through a named source | Name the extension (`source: pbx is pb extend { join_one: pa … }`), then `pc is pbx -> { … }`: the query then reads `pb`'s table |
| A persisted view, named query or rollup over a query-shaped stored source, a join of two or more stored sources, or a stored base in another file | Refused under `#(materialize)` | Built over those tables, under either spelling, when the downstream's model imports each stored base's declaring file itself. A base reached only through another file's import (`m.malloy` imports `b.malloy`, which extends `orders` from `a.malloy`) is planned as on 0.24.x: over a `#@ persist` base the downstream reads its table through the files between, when there are at most seven of them (with more, it is refused, `upstream_table_unusable`, and answered live); over a `#(materialize)` base it is refused (`upstream_table_unusable`) and answered live however many files are between, never recomputed from the warehouse (a rollup there is built from its base's definition, as on 0.24.x) | For a `#(materialize)` base, have the downstream read the stored base through its own model's import of the base's file: declare the refinement the downstream reads in that model (`import { orders } from "a.malloy"`, then `source: s is orders extend { … }`). Adding a direct import beside a refinement that another file defines does not rebind it: that downstream is still refused |

### An incremental extension on a computed watermark of its parent's name (#2486)

An incremental `#(materialize)` extension whose watermark has the name of its incremental parent's
was refreshed by a delta coordinated with the parent's. For a computed watermark that was decided by
name only, so an extension that computes the field another way could miss a late row. It now follows
the parent by delta only when it defines the watermark as the parent does.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| An incremental extension whose computed watermark has its incremental parent's name, but which the extension defines differently: it declares the field again with another expression (`loaded_at is event_time` over the parent's `loaded_at is ingest_time`), or redefines a field, join or join key the watermark reads | Refreshed by delta from the parent's start, a value of the parent's column: the rows the parent restated were not re-read, and a late row below the extension's own start was missed | **Builds differently:** rebuilt in full over the parent's table whenever that table changed, with the package warning `materialize-extension-full-refresh` ("has the name of the parent's watermark but not its definition"). Its address is unchanged | Rows a delta already missed stay missing from its table until its next full rebuild, which runs the next time the parent's table changes. To recover them at once, rebuild it once with `reseed`. On a server that builds its own tables, run `malloy-pub materialize --environment <env> --package <pkg> --source <name> --reseed`: it also rebuilds in full the incremental sources the extension is built over, its parent among them (without `--source`, every incremental source in the package). A host that builds the package's tables sets `BuildInstruction.reseed` on that source alone; the CLI's local run is refused for a package bound to a host manifest. To refresh it by delta again, make its watermark read as the parent's does: inherit the watermark, and the fields and joins it reads, as the parent defines them, keeping any other computation under another name |
| An extension that inherits the parent's computed watermark unchanged, or declares it again with the same definition, or a watermark that is a plain column of the same name | Delta | Delta, unchanged | Nothing |

### A BigQuery build that reads two dataset locations (#2452)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A database `#(materialize)`, `#@ persist`, persisted view or query, or `#(rollup)` on BigQuery whose build reads datasets in two locations (a `US` table joined to an `EU` one) | Planned, then every build failed at the warehouse | Refused at plan under its `*-not-built` warning, `RefusedSource.reason` `cross_connection_location`, naming each location and its datasets; the source answers live. A location that cannot be read refuses nothing | To read the two sides in one database, declare an `#(extract)` of each side and query the extracts. No stored table is built over an extract (`extract_reader_stored`), so the refused build stays answered live |

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| An admin API request (`PUBLISHER_ADMIN_PORT`) whose `Host` is not `localhost`, an address in `127.0.0.0/8`, `[::1]` or a name in `admin.allowedHosts` (an empty `Host` and `0.0.0.0` included; the name is matched without its port, in any case, and with or without one trailing dot) | Answered | `403 HOST_NOT_ALLOWED`. One exception: a request to `/health*` (or `/metrics` on an admin-only process) with neither `Origin` nor `Sec-Fetch-Site` is answered when its `Host` is an IP literal, `0.0.0.0` included, as a probe or scrape by pod IP sends | #2459 |
| An admin API request whose `Host` passes the check above, carrying an `Origin` other than the listener's own, or a `Sec-Fetch-Site` other than `same-origin` or `none` (a browser page from another origin, such as a dev server on `localhost:3000`, or a browser request that carries an `Origin` from behind a TLS-terminating proxy) | Answered | `403 CROSS_ORIGIN_REFUSED`. A request with neither header, as `curl`, a script or a control plane sends, passes this check, but the `Host` check in the row above still applies to it | #2459 |
| An admin table `PUT` that replaces a table, or a load into one, when a materialization build marked the table as its own | Wrote the table, and the package then served what was written | `409 TABLE_OWNED_ELSEWHERE`, nothing written; the message names the package that built it. Write another table. To remove the build's table, follow [Dropping a run's tables](materialization.md#dropping-a-runs-tables) on the serving API, not the admin API's table `DELETE`: its drop route refuses while a run still uses the table, but it sees only this server, so rule out other servers and readers first | #2459 |
| A query whose timeout (`PUBLISHER_QUERY_TIMEOUT_MS`) fires and whose driver finishes the statement anyway (DuckDB, Postgres, MySQL, Trino) | `200` with the rows, after the deadline | `504`, at the deadline on DuckDB (its statement is now interrupted) and when the statement ends elsewhere. Applies to the model query route, MCP `execute_query`, the report panel, and raw `sqlQuery` on a connection that does not stream (MySQL, Trino); a streaming one (DuckDB, Postgres) already answered `504` there, after the statement ended. On Postgres, MySQL and Trino the statement may have completed: a raw write that answers `504` may have been applied, so check before resending it | #2493 |
| A query whose client went away (a disconnect, a cancelled MCP call) before it answered | Ran to its end; its access record said `ok` when it finished | Cancelled where the driver allows ([which dialects](configuration.md#cancelling-a-running-query)); the access record says `cancelled`, `499`, even when the statement finished anyway. The raw SQL routes `sqlQuery`, `sqlSource` and `sqlTemporaryTable` now cancel on a disconnect too | #2493 |
| `sqlSource` whose describe outlasts `PUBLISHER_QUERY_TIMEOUT_MS` | Waited for it | `504`, like the other query routes | #2493 |
| A Postgres statement that finds no free session | Waited up to 30 s, then `503 CONNECTION_POOL_EXHAUSTED` | Waits up to 10 s (`sessions.waitMs`), then `503 CONNECTION_POOL_EXHAUSTED` with a `Retry-After` and a `pool` body field saying why | #2461 |
| A package load whose schema read waits out every session this server may open on its database | `503 DATABASE_BUSY` | `503 CONNECTION_POOL_EXHAUSTED`; `DATABASE_BUSY` stays for the database's own refusals | #2461 |
| A Postgres statement whose own login is still running when `sessions.waitMs` runs out | — | `502 CONNECTION_FAILED`, "Connection '…' did not finish logging in to its database within 10 s (sessions.waitMs)" | #2461 |
| A query Postgres cancelled for its statement timeout (57014) | `400` | `504`, as every other timeout. A query's statement timeout is now 30 s under its timeout, so the database cancels first | #2461 |
| A query request (REST body, legacy `/projects/…/query`, or MCP `execute_query`) with `timeoutMs` | — | New, optional: the query's own timeout, up to `query.maxTimeoutMs`. Over the cap, `null`, or not a whole number of milliseconds: `400` (MCP `InvalidParams`) | #2461 |

### Materialization values (#2395)

| Where | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| v0 `BuildPlanEntry.origin`, v1 `kind`, for a `#@ persist` source | `persist` | `materialize`. `persist` stays in the enums: an extract of a query-shaped source still names it | #2395 |
| `SourceMaterialization.origin` (v0), `kind` (v1), for a `#@ persist` source | `persist` | `materialize`; `persist` is removed from the enum | #2395 |
| The `*-not-built` and `*-invalid` warnings of a `#@ persist` source | `persist-not-built`, `persist-invalid` | `materialize-not-built`, `materialize-invalid` (a raw-text `name=` check still also reports `persist-invalid`) | #2395 |
| `persist-not-materializable` (package warning and load-failure code) | Produced | Removed: no server sends it, so it is gone from the spec and docs | #2395 |
| `storedColumns` of a `#@ persist` source's build plan entry | Listed every field of the source, the dimensions its `extend` computes at read included | Lists only the columns its build writes (the same set as its planned columns); a dimension the `extend` computes is no longer listed, since the table never held it | #2395 |
| `OmittedSource.reason` for a `#@ persist` source's failed planning | `persist_companion_failed` | `materialize_companion_failed`; `persist_companion_failed` is removed from the spec, the docs and the `publisher_materialization_plan_omitted_total` metric's `reason` values | #2395 |

### Response fields

| Field | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `cause` on a 503 `QUERY_RESOURCES_EXHAUSTED` body (REST), and in an MCP tool error's `details` | Absent: the one reason covered both a query that ran out of memory and one whose spill to disk a package sandbox refused | `memory` (DuckDB ran out of the memory available to the query, which the queries on one instance share, so a query that fits alone can get it; also when a spill outgrew the space it may use) or `spill_refused` (the query needed to spill to disk, and a package's sandboxed DuckDB may not), a stable set | Nothing required. A client that advises its user can branch on it. For either cause, retrying unchanged succeeds only if other queries were holding the memory (for a `memory` from a spill that outgrew its temp space, the spill space); otherwise narrow the query or ask the operator to raise the limit the message names | #2485 |
| `RefusedSource.reason` | No `cross_connection_location` | `cross_connection_location`: a BigQuery build whose reads span two dataset locations (section 1) | A client that switches over the reason handles the new value | #2452 |
| A publish's answer and its dry run (`POST …/packages`) | No input contract | Additive: `inferredContracts`, `inputs` (each with `findings`) and, from a load that captured one, `contract` (`contractsMalloy` and `schema`, the machine form). See [inputs.md](inputs.md) | Nothing | #2452 |
| `/status` | No `inputFindings` | `inputFindings`: each loaded version's binding-check findings (`load-type-field-*`, `load-table-*`, `load-connection-unavailable`, `load-contract-large`), reported only: in this release nothing is refused | Nothing; watch it for a version whose inputs drifted | #2452 |
| `LoadFinding.severity`, and the finding `load-input-columns-added` (on `/status` `inputFindings`, and on each input's `findings` in a publish answer that loads against a kept contract) | `error` or `warn`; a column added to a table or query after publish is reported nowhere | A third value, `info`, carried by `load-input-columns-added`: a table or `.sql()` query an inferred contract reads gained columns since the contract was captured; never for a declared contract (`virtual('h')::T` or `table('t')::T`). It refuses nothing. On the publish answer `detail.columnsAdded` names the columns; `/status` carries the code without `detail`, as for every finding. A reload of a published version answers it unchanged, with no findings | A client that switches over `severity` handles `info`. A host that sees the finding publishes a new version that captures its own contract, which takes the columns in: a publish naming the old version's `contractLocation` reuses that contract and keeps reporting them. In this release a load compiles live, so a source that exposes every column may already answer for one | #2499 |
| `contractLocation` on a publish body, a manifest bind (`PUT …/versions/{v}/manifest`) and a reload (`GET …/packages/{pkg}?reload=true`); `strict=true` on a reload | Not accepted | Accepted: where a host keeps a version's contract, read in place of a capture; `?reload=true&strict=true` is the one-time capture load of a version with no contract. A location must be under the environment's package storage or a `contractLocationRoots` root, or the request is a 400 | A host that keeps contracts stores the `contract` a capturing load returns and names it as `contractLocation`; nothing otherwise | #2452 |
| `GET /api/v0/status` `databases` | — | New: one entry per configured Postgres database, from load, with its sessions, `cap`, the cap in force (`capEffective`, which folds in `sessions.total`), `connections: [{ environment, connection }]`, and `findings` for a refused attach | Read it to size each database ([connections.md](connections.md#sizing-the-session-budget)) | #2461 |
| A build's `SourceFailure` (and an extract's) that the session broker refused | `code` absent | `code: "connection_pool_exhausted"`, `retryAfterSeconds` and `pool`, `retryable: true` (v1 `reason` `CONNECTION_POOL_EXHAUSTED`) | Retry the build after `retryAfterSeconds` | #2461 |
| A connection's `sessionLimit`, `pooler` and `buildStatementTimeoutMs` | — | New, optional connection fields | Nothing, unless you need them | #2461 |

## 3. Operators

### Configuration that fails at load

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| An `admin.allowedHosts` entry that is not a hostname, an IPv4 address or a bracketed IPv6 address (a scheme, port or path, a leading `.` or `*`, or a trailing dot) | — (new setting) | Startup fails | Write each entry as a bare name or address | #2459 |
| A DuckDB connection whose `setupSQL` leaves a transaction open (a `BEGIN` without a matching `COMMIT` or `ROLLBACK`); only where `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set | 0.24.0: opened, and held the transaction for the connection's whole life. 0.24.1 already refuses it, as 0.25.0 does | The connection fails to open: `The setupSQL of DuckDB connection "<name>" leaves a transaction open` | End every transaction the `setupSQL` begins | #2472 (already in 0.24.1) |
| A `publisher.db` DuckDB cannot read (not a database file, cut short, or a block or log entry that fails its check) | Startup failed: up and not ready, `PUBLISHER_INIT_FAILED` with DuckDB's text | Startup fails the same way, with the new code `PUBLISHER_STORE_UNREADABLE`; `PUBLISHER_INIT_FAILED` and `initError` say why and list the ways to recover | Match on the code, not DuckDB's text. Restore the whole backup set, or set the new `store.onUnusable: recreate` where the store is a projection an orchestrator rebuilds ([migrations.md](migrations.md)) | #2363 |

### Query cancellation metric

- **New counter.** `publisher_query_cancelled_total{reason,surface,dialect,cancelled_at_driver}`
  counts every query cancelled by a timeout or a client that went away, and whether the database
  was told to stop the statement ([cancelling a running query](configuration.md#cancelling-a-running-query)).
  `publisher_query_timeout_total` still counts every 504, now including a timed-out query whose
  driver finished late, which 0.24.x answered `200` (#2493).

### The admin listener

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| Callers reach the admin port by a name other than loopback (a Kubernetes service name, `host.docker.internal`) | Answered | Refused, `403 HOST_NOT_ALLOWED`; startup warns when `PUBLISHER_ADMIN_HOST` is off loopback and `admin.allowedHosts` is empty | Set `admin.allowedHosts` (`PUBLISHER_ADMIN_ALLOWED_HOSTS`, `--admin-allowed-hosts`, comma-separated) to the name in every `Host` the listener receives, without its port or a trailing dot. Behind a proxy that rewrites `Host`, list the rewritten name; the proxy owns the check on the name clients send. Behind a TLS-terminating proxy, a browser request that carries an `Origin` is refused, since its `https` origin never matches the listener's `http` one, and no setting allows it ([ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api)) | #2459 |

### Postgres sessions (#2461)

Every Postgres session now comes from one broker per process, with one budget per database
(host, port and database name; behind an SSH tunnel, the far end), shared by every connection and
environment that reaches it ([connections.md](connections.md#sizing-the-session-budget)).

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `postgres.poolMax` (`PUBLISHER_POSTGRES_POOL_MAX`, `--postgres-pool-max`) | The most sessions each Postgres connection opened | A deprecated alias of `sessions.perDatabase` (default 5): the most sessions this server opens on one database, shared by every connection and environment that reaches it. Three connections to one database at 5 each used to open up to 15; now they share 5 | Size each database: the cap times the servers that reach it, plus build runners and headroom, under `max_connections` and the role's `CONNECTION LIMIT`. Raise `sessions.perDatabase`, or set a connection's `sessionLimit` | #2461 |
| The wait for a free session | 30 s | 10 s (`sessions.waitMs`) | Raise `sessions.waitMs` if callers relied on the longer wait | #2461 |
| A statement's timeout on the database | The connection's own `statementTimeoutMilliseconds`, if any | A query's is 30 s under its timeout (270 s at the default), a catalog read's 30 s, a build statement's 60 min (`sessions.buildStatementTimeoutMs`, or a connection's `buildStatementTimeoutMs`); a connection's own still wins when lower | Raise `query.timeoutMs`, `query.maxTimeoutMs` or `sessions.queryStatementTimeoutMs` if long queries now time out | #2461 |
| A DuckDB connection's attached Postgres database | Opened sessions outside any cap | Holds one query session of its database, above the query floor and leaving room for one federated build (one fits from a cap of 5); one past that room is refused at load (`sessions-cap-too-small`, naming the cap that would hold it). The room does not grow with every cap: one attach fits at a cap of 2, none at 3 or 4, so raising a cap from 2 to 3 or 4 refuses an attach that loaded before | Raise `sessions.perDatabase` to the cap the warning names | #2461 |
| A federated build (an extract or materialization over a Postgres source, read through DuckDB) on a database whose cap is below 4 | Ran | Refused at once, `sessions-cap-too-small` naming the connection and the cap of 4 it needs: the build holds its attach and its own statement beside the floors | Raise `sessions.perDatabase` (or the connections' `sessionLimit`) to at least 4 | #2461 |
| A connection with `pooler: "transaction"` | — (new field) | Session reuse and every per-session setting off, the connection's own `setupSQL` and statement timeout included; the log says so once | Put what the setup did into the pooler's or the role's settings | #2461 |
| A statement that sets a custom (dotted) setting (`set_config`, `SET app.x`) | — | Its session is closed instead of reused, so the next caller never reads `''` for an unset setting | Nothing | #2461 |
| New settings | — | `sessions.perDatabase`, `sessions.total`, `sessions.waitMs`, `sessions.queueMax`, `sessions.idleMs`, `sessions.maxLifetimeMs`, `sessions.loginsPerSecond`, `sessions.loginBurst`, `sessions.statementsPerDatabase`, `sessions.breaker`, `sessions.queryStatementTimeoutMs`, `sessions.metadataStatementTimeoutMs`, `sessions.buildStatementTimeoutMs`, `query.maxTimeoutMs` ([configuration.md](configuration.md)) | Nothing; the defaults hold | #2461 |

### SQL Server sessions (#2468)

Every SQL Server session now comes from the same broker and per-database budget as Postgres (the
server, the instance name or else the port, and the database name, folded to lower case), in place
of the driver's own pool per connection ([connections.md](connections.md#sql-server-type-sqlserver)).

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| Several SQL Server connections or environments that reach one database | Each connection had the driver's own pool, up to 4 sessions (`poolMax`) | They share `sessions.perDatabase` (default 5), lowered by any of their `sessionLimit`s; the connector's `poolMin` and `poolMax` no longer apply. Three connections that could hold 12 sessions now share 5 | Size each database under its `user connections` (or Azure SQL's session limit): raise `sessions.perDatabase`, or set a connection's `sessionLimit` | #2468 |
| A SQL Server statement's timeout | The connector's `requestTimeoutMs` (10 min unset), which bounds only the wait for the first row | A wall-clock deadline on the whole statement: a query's is 30 s under its timeout (270 s at the default), a catalog read's 30 s, an extract read's 60 min; a connection's own `requestTimeoutMs` still wins when it is lower. A query past it answers `504` as a timeout | Raise `query.timeoutMs`, `query.maxTimeoutMs` or `sessions.queryStatementTimeoutMs` if long queries now time out | #2468 |
| A login refused for lack of room (17809, or Azure SQL's 10928, 10929 or 10936) | 424 `CONNECTION_AUTH_FAILED`, or 502 where the server hung up | Opens the database's breaker; a statement that cannot get a session answers `503 CONNECTION_POOL_EXHAUSTED` with a `Retry-After` | Back off on the 503 | #2468 |
| A login Azure SQL could not serve (40197, 40501, 40613: a database being moved, throttled, or a serverless one paused) | 424 `CONNECTION_AUTH_FAILED` | 502 `CONNECTION_FAILED`, as unreachable | Retry; do not rotate credentials for it | #2468 |
| The program name a SQL Server session logs in with (`APP_NAME()`, `program_name`) | `node-mssql` | `malloy-publisher`, unless the connection sets an `applicationName` | Update a Resource Governor classifier, logon trigger or monitoring that matches on the old name | #2468 |
| `pooler` on a SQL Server connection | — (new field) | Ignored, with a warning: there is no transaction-mode pooler for SQL Server | Nothing | #2468 |

### Materialization metrics and rebuilds

- **Metrics.** The `kind` and `origin` labels of a `#@ persist` source's build, refusal and plan
  metrics read `materialize`. Update dashboards and alerts that filter on `persist` (#2395).
- **Rebuilds.** None on upgrade: a query-shaped `#@ persist` source keeps its content address, and
  a bound table keeps serving, also when a source sharing its build is refused (#2395). The one
  exception: when a model's `#@ persist` sources cannot be planned for the name fold, a source
  sharing a build with a refused one may move address and rebuild once, logged and counted as the
  plan finding `fold_siblings_unplanned`. A source
  that had no table before (a table-shaped one, or one whose extension was refused with it, in the
  shapes listed in section 1) is built for the first time on the next run. Moving a line to
  `#(materialize)` rebuilds that source once.
- **Full refreshes of a redefined watermark.** An incremental extension whose computed watermark has
  its parent's name but another definition is rebuilt in full over the parent's table whenever that
  table changed, in place of a delta, and warns `materialize-extension-full-refresh` (#2486). Expect
  more compute for such a source, until its watermark is the parent's. Rows its deltas missed before
  the upgrade stay missing until that first full rebuild; `reseed` it once to recover them at once
  (section 1 says how). With the CLI's `--source <name> --reseed`, the incremental sources it is built
  over, its parent among them, rebuild in full too; a host's `BuildInstruction.reseed` on the one
  source rebuilds it alone.

### The memory governor

Only when `memory.maxBytes` is set (`PUBLISHER_MEMORY_MAX_BYTES`, `--memory-max-bytes` or the config
file); with it unset or `0` nothing here changes.

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `memory.maxBytes` set, and back-pressure held (it starts when RSS reaches the high-water mark and lasts until RSS falls to the low-water mark, so RSS between the two keeps it) with the memory native (DuckDB), nothing in flight, and RSS not 5% or more below what it was when the wait began (such a fall restarts the wait) | Back-pressure held for good: every query and load answered 503, `/status` said `throttled`, and `/health/readiness` stayed `200` | After `memory.stuckReadinessAfterMs` (10 minutes) the governor counts itself stuck: `/health/readiness` answers `503 {"status":"DOWN","reason":"MEMORY_STUCK"}`, liveness stays `200`, and `publisher_memory_stuck` reads `1` ([details](deployment.md#a-memory-governor-stuck-on-native-memory)) | Give the container a `readinessProbe` on `/health/readiness`: only then does the orchestrator stop routing to the stuck pod. Alert on `publisher_memory_stuck` | #2482 |
| The same, still stuck `memory.stuckExitAfterMs` (20 minutes) after readiness failed, so with the default waits at least 30 minutes after the conditions first held | The process kept running | The process shuts down as on SIGTERM, without the drain, and exits with code `1`, so that it is restarted | Run it where something restarts it: Kubernetes, or Docker with a restart policy (`--restart unless-stopped`). Otherwise set `memory.stuckExitAfterMs` to `0` wherever the server reads it (`PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS=0`, `--memory-stuck-exit-after-ms 0` or the config file; a flag wins over the variable): the process then stays up and unready until the condition clears | #2482 |

### Input contracts (#2452)

- **Storage.** Migration `0022_version_contracts` adds the `version_contracts` table to
  `publisher.db`; a standalone server keeps each published version's captured contract there. The
  migration is compatible with 0.24.x, which ignores the table.
- **More catalog reads per load.** A version's first load reads each table's native types from
  its catalog to capture its contract; each later load reads its inputs again, fresh, for the
  binding check. Those reads are the check's own: they never change what a load compiles or plans.
- **A package over 5000 columns warns.** A version whose inferred contract holds more columns than
  `contractLargeColumns` (5000 by default) now carries the `load-contract-large` warning, which
  fails `check` under `--check-fail-on-warnings`. Raise the setting, or narrow what the package
  reads.
- **A host-owned version with no contract compiles live** and is not checked until the host runs
  its one-time capture load (`GET …/packages/{pkg}?reload=true&strict=true`) and names the
  contract it returns as `contractLocation`.
- **New settings.** `contractLargeColumns` (`PUBLISHER_CONTRACT_LARGE_COLUMNS`,
  `--contract-large-columns`, default 5000): the column count above which a contract warns
  `load-contract-large`. `contractLocationRoots` (`PUBLISHER_CONTRACT_LOCATION_ROOTS`,
  `--contract-location-roots`, default empty): the `gs://`, `s3://` or absolute-path roots a
  `contractLocation` may be under, besides the environment's package storage. Unset, nothing
  changes; a relative path, another scheme or a bucket with no `/` after it fails startup. See
  [configuration.md](configuration.md).

## 4. Check before you upgrade

1. **Find `#@ persist` lines on sources** (`grep -rn '#@ persist' --include='*.malloy'`), and run a
   dry-run publish (`POST …/packages?dryRun=true`) of each package that has one against a 0.25.0
   server (a preview started from the new release, not the running 0.24.x one, whose planner still
   reports the 0.24.x verdicts, `persist-not-materializable` among them): read its
   `materialize-*` warnings and serve verdicts before the upgrade, as
   [materialization-migration.md](materialization-migration.md#upgrading-to-0250-persist-on-a-source-is-materialize)
   describes.
2. **Find dashboards and alerts that filter materialization metrics on `kind` or `origin` `persist`**;
   a `#@ persist` source's metrics read `materialize`.
3. **Find clients that read `persist` from `BuildPlanEntry.origin` / `kind` or
   `SourceMaterialization.origin` / `kind`**, or match `persist-not-built`, `persist-invalid`,
   `persist-not-materializable` or `persist_companion_failed`, and move them to the values in
   section 2.
4. **Find BigQuery builds that read two dataset locations**: a dry-run publish against 0.25.0
   reports each under `*-not-built` with `cross_connection_location`, and it is answered live. To
   read the two sides in one database, declare an extract of each side and query the extracts (no
   stored table is built over an extract), and handle the new `RefusedSource.reason` value in
   clients that switch over it.
5. **Clients that advise users on a 503 `QUERY_RESOURCES_EXHAUSTED`** can branch on its new `cause`
   field (section 2); no client change is required.
6. **Find every `Host` the admin port** (`PUBLISHER_ADMIN_PORT`) **receives** other than `localhost`
   or a loopback address (behind a proxy that rewrites it, the rewritten name), and list their names,
   without a port or a trailing dot, in `admin.allowedHosts`
   ([section 3](#the-admin-listener)).
7. **Find DuckDB connections whose `setupSQL` begins a transaction** it does not end, where
   `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set, and end it ([section 3](#configuration-that-fails-at-load)).
8. **Find whether the memory governor is on**: `--memory-max-bytes` on the command line,
   `PUBLISHER_MEMORY_MAX_BYTES` (or the older `PUBLISHER_MAX_MEMORY_BYTES`) in the server's
   environment, or `memory.maxBytes` in `publisher.config.json`, nonzero. If it is, confirm the
   process runs under a restart policy, or set `memory.stuckExitAfterMs` to `0` there too, and give
   the container a `readinessProbe` on `/health/readiness`.
9. **Look for `materialize-extension-full-refresh` warnings that say "has the name of the parent's
   watermark but not its definition"** in a dry-run publish against a 0.25.0 server
   ([section 1](#an-incremental-extension-on-a-computed-watermark-of-its-parents-name-2486)); each names an
   extension that now rebuilds in full when its parent changes. Reseed each once after the upgrade:
   rows its deltas missed are not restored until a full rebuild. On a server that builds its own
   tables, `malloy-pub materialize --environment <env> --package <pkg> --source <name> --reseed`
   (which also rebuilds in full the incremental sources it is built over); a host sets
   `BuildInstruction.reseed` on that source alone.
10. **Find Postgres databases several connections or environments reach.** Each now shares one cap
    of `sessions.perDatabase` (default 5), where each connection had its own `postgres.poolMax`;
    raise it, or set a connection's `sessionLimit`, so the sum over your servers stays under the
    database's `max_connections`. At the default cap of 5, one attached Postgres database fits per
    database ([section 3](#postgres-sessions-2461)).
11. **Update clients** that read `503 DATABASE_BUSY` from a package load, `400` for a statement
    timeout, or retried after 30 s ([section 2](#2-api-clients-and-hosts)).
12. **Find SQL Server databases several connections or environments reach.** They now share one
    cap of `sessions.perDatabase` (default 5), where each connection had the driver's pool of up to
    4; raise it, or set a connection's `sessionLimit`, so the sum over your servers stays under the
    database's `user connections` ([section 3](#sql-server-sessions-2468)).
