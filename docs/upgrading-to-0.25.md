<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 is a breaking minor: `#@ persist` on a source is read as `#(materialize)`, some
materialization values change, a few package shapes build, refuse or fail the load differently, and
Postgres sessions are budgeted per database, with new statuses and settings.
This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, materialization values and response fields.
3. [Operators](#3-operators): configuration that fails at load, the admin listener, Postgres sessions,
   and materialization metrics and rebuilds.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below has merged to `main` and ships in 0.25.0. This guide is filled in as changes
merge, so a section with no rows is not yet a statement that nothing changed there: until the
release, the [Next release](https://github.com/malloydata/publisher/issues/2227) issue's notes are
the full list. Each row cites the pull request that made it: #2363, #2395, #2459, #2461, #2473, #2485; and, since 0.24.0, #2472
(released in 0.24.1).

## 1. Package authors (models)

Nothing that loads on 0.24.x fails the load on 0.25.0, except two cases (see the `#@ persist` table
below): two `#@ persist` sources that write one `name=` on a connection, which 0.24.x already refused
at publish; and a source under a dot-directory (`.shared/…`) that a model reaches, written with both
`#@ persist` and `#(materialize)`, which now fails the load (`materialize-invalid`) as the same
declaration in a model's own file always did. Remove one of the two annotations before upgrading.

No model is validated differently because of the new load deadline (#2473), but a load that took
longer than four minutes on 0.24.x, counting its fetch and its waits for the package's lock and for a
worker, now fails with 504 `PACKAGE_LOAD_TIMEOUT` at the default `packageLoad.timeoutMs`: raise the
setting for such a package ([section 3](#package-loads-2473)).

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

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| An admin API request (`PUBLISHER_ADMIN_PORT`) whose `Host` is not `localhost`, an address in `127.0.0.0/8`, `[::1]` or a name in `admin.allowedHosts` (an empty `Host` and `0.0.0.0` included; the name is matched without its port, in any case, and with or without one trailing dot) | Answered | `403 HOST_NOT_ALLOWED`. One exception: a request to `/health*` (or `/metrics` on an admin-only process) with neither `Origin` nor `Sec-Fetch-Site` is answered when its `Host` is an IP literal, `0.0.0.0` included, as a probe or scrape by pod IP sends | #2459 |
| An admin API request whose `Host` passes the check above, carrying an `Origin` other than the listener's own, or a `Sec-Fetch-Site` other than `same-origin` or `none` (a browser page from another origin, such as a dev server on `localhost:3000`, or a browser request that carries an `Origin` from behind a TLS-terminating proxy) | Answered | `403 CROSS_ORIGIN_REFUSED`. A request with neither header, as `curl`, a script or a control plane sends, passes this check, but the `Host` check in the row above still applies to it | #2459 |
| An admin table `PUT` that replaces a table, or a load into one, when a materialization build marked the table as its own | Wrote the table, and the package then served what was written | `409 TABLE_OWNED_ELSEWHERE`, nothing written; the message names the package that built it. Write another table. To remove the build's table, follow [Dropping a run's tables](materialization.md#dropping-a-runs-tables) on the serving API, not the admin API's table `DELETE`: its drop route refuses while a run still uses the table, but it sees only this server, so rule out other servers and readers first | #2459 |
| A Postgres statement that finds no free session | Waited up to 30 s, then `503 CONNECTION_POOL_EXHAUSTED` | Waits up to 10 s (`sessions.waitMs`), then `503 CONNECTION_POOL_EXHAUSTED` with a `Retry-After` and a `pool` body field saying why | #2461 |
| A package load whose schema read waits out every session this server may open on its database | `503 DATABASE_BUSY` | `503 CONNECTION_POOL_EXHAUSTED`; `DATABASE_BUSY` stays for the database's own refusals | #2461 |
| A Postgres statement whose own login is still running when `sessions.waitMs` runs out | — | `502 CONNECTION_FAILED`, "Connection '…' did not finish logging in to its database within 10 s (sessions.waitMs)" | #2461 |
| A query Postgres cancelled for its statement timeout (57014) | `400` | `504`, as every other timeout. A query's statement timeout is now 30 s under its timeout, so the database cancels first | #2461 |
| A query request (REST body, legacy `/projects/…/query`, or MCP `execute_query`) with `timeoutMs` | — | New, optional: the query's own timeout, up to `query.maxTimeoutMs`. Over the cap, `null`, or not a whole number of milliseconds: `400` (MCP `InvalidParams`) | #2461 |
| A package load that runs out of time: a publish, a dry run or a reload (REST, the legacy `/projects` routes, MCP `reload_package`) whose compile ran past twice `packageLoad.jobTimeoutMs`, or now one that runs past the new `packageLoad.timeoutMs` | 503 `ADMISSION_REFUSED`, `Retry-After: 5` | 504 `PACKAGE_LOAD_TIMEOUT`, no `Retry-After`; the message names the phase the load was in and the setting. A boot or watch load's `/status` `loadErrors` entry carries the code `package-load-timeout`. Nothing is committed, so the package serves what it served before, with one exception: publishing a version the server already holds with a new `manifestLocation` records the location before the version loads, and a load that then runs out of time leaves it recorded (the message says so). If that version is already loaded, a bind that runs out of time is not a 504: as any bind failure, the publish answers 200 with `manifestBindingStatus: bind_failed`. Treat a 504 as a failure of that request, and do not retry it automatically or at once: the same load usually meets the same bound. A retry later can succeed when the time went to waiting (another operation held the package, a database was slow). If loads legitimately take longer, raise `packageLoad.timeoutMs` (or `packageLoad.jobTimeoutMs` when the message names the compile) | #2473 |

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
| A DuckDB connection's attached Postgres database | Opened sessions outside any cap | Holds one query session of its database, above the query floor and leaving room for one federated build (one fits from a cap of 5); one past that room is refused at load (`sessions-cap-too-small`, naming the cap that would hold it) | Raise `sessions.perDatabase` to the cap the warning names | #2461 |
| A federated build (an extract or materialization over a Postgres source, read through DuckDB) on a database whose cap is below 4 | Ran | Refused at once, `sessions-cap-too-small` naming the connection and the cap of 4 it needs: the build holds its attach and its own statement beside the floors | Raise `sessions.perDatabase` (or the connections' `sessionLimit`) to at least 4 | #2461 |
| A connection with `pooler: "transaction"` | — (new field) | Session reuse and every per-session setting off, the connection's own `setupSQL` and statement timeout included; the log says so once | Put what the setup did into the pooler's or the role's settings | #2461 |
| A statement that sets a custom (dotted) setting (`set_config`, `SET app.x`) | — | Its session is closed instead of reused, so the next caller never reads `''` for an unset setting | Nothing | #2461 |
| New settings | — | `sessions.perDatabase`, `sessions.total`, `sessions.waitMs`, `sessions.queueMax`, `sessions.idleMs`, `sessions.maxLifetimeMs`, `sessions.loginsPerSecond`, `sessions.loginBurst`, `sessions.statementsPerDatabase`, `sessions.breaker`, `sessions.queryStatementTimeoutMs`, `sessions.metadataStatementTimeoutMs`, `sessions.buildStatementTimeoutMs`, `query.maxTimeoutMs` ([configuration.md](configuration.md)) | Nothing; the defaults hold | #2461 |

### Package loads (#2473)

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `packageLoad.timeoutMs` (`PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS`, `--package-load-timeout-ms`), new | None: only a load's compile was bounded, at twice `packageLoad.jobTimeoutMs`; its fetch, its waits and the work after the compile were not | One deadline per package load, until it commits: from a request's arrival for a publish, a dry run or a reload; from its own start for a shared load of a published version; and from when a worker takes its job for a boot, watch or background load. At the deadline the load is cancelled (its fetch, its worker job, its Postgres statements) and answers 504 `PACKAGE_LOAD_TIMEOUT`. Defaults to twice `packageLoad.jobTimeoutMs` (4 minutes) | Nothing at the default. Raise it if packages legitimately take longer to load, a fetch from a slow location or a database slow to answer schema reads, say ([deployment.md](deployment.md#a-load-that-runs-out-of-time)) | #2473 |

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
4. **Clients that advise users on a 503 `QUERY_RESOURCES_EXHAUSTED`** can branch on its new `cause`
   field (section 2); no client change is required.
5. **Find every `Host` the admin port** (`PUBLISHER_ADMIN_PORT`) **receives** other than `localhost`
   or a loopback address (behind a proxy that rewrites it, the rewritten name), and list their names,
   without a port or a trailing dot, in `admin.allowedHosts`
   ([section 3](#the-admin-listener)).
6. **Find DuckDB connections whose `setupSQL` begins a transaction** it does not end, where
   `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set, and end it ([section 3](#configuration-that-fails-at-load)).
7. **Find Postgres databases several connections or environments reach.** Each now shares one cap
   of `sessions.perDatabase` (default 5), where each connection had its own `postgres.poolMax`;
   raise it, or set a connection's `sessionLimit`, so the sum over your servers stays under the
   database's `max_connections`. At the default cap of 5, one attached Postgres database fits per
   database ([section 3](#postgres-sessions-2461)).
8. **Update clients** that read `503 DATABASE_BUSY` from a package load, `400` for a statement
   timeout, or retried after 30 s ([section 2](#2-api-clients-and-hosts)).
9. **Update clients** that retry a 503 from a publish or a reload: a package load that runs out of
   time is now a 504, a failure of that request not to retry automatically or at once (a retry later
   can succeed when the time went to waiting; [section 2](#2-api-clients-and-hosts)).
