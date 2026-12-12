<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses, warns or reports differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): configuration, defaults, probes and process behavior.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below has merged to `main` and ships in 0.25.0. Each row cites the pull request that
made it: #2363, #2459, #2485; and, since 0.24.0, #2472 (released in 0.24.1). This guide is filled in
as changes merge, so a section with no rows is not yet a statement that nothing changed there: until
the release, the [Next release](https://github.com/malloydata/publisher/issues/2227) issue's notes
are the full list.

## 1. Package authors (models)

Nothing that loads on 0.24.x fails the load on 0.25.0.

### Reported differently

| Written | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| An admin API request (`PUBLISHER_ADMIN_PORT`) whose `Host` is not `localhost`, an address in `127.0.0.0/8`, `[::1]` or a name in `admin.allowedHosts` (an empty `Host` and `0.0.0.0` included; the name is matched without its port, in any case, and with or without one trailing dot) | Answered | `403 HOST_NOT_ALLOWED`. One exception: a request to `/health*` (or `/metrics` on an admin-only process) with neither `Origin` nor `Sec-Fetch-Site` is answered when its `Host` is an IP literal, `0.0.0.0` included, as a probe or scrape by pod IP sends | #2459 |
| An admin API request whose `Host` passes the check above, carrying an `Origin` other than the listener's own, or a `Sec-Fetch-Site` other than `same-origin` or `none` (a browser page from another origin, such as a dev server on `localhost:3000`, or a browser request that carries an `Origin` from behind a TLS-terminating proxy) | Answered | `403 CROSS_ORIGIN_REFUSED`. A request with neither header, as `curl`, a script or a control plane sends, passes this check, but the `Host` check in the row above still applies to it | #2459 |
| An admin table `PUT` that replaces a table, or a load into one, when a materialization build marked the table as its own | Wrote the table, and the package then served what was written | `409 TABLE_OWNED_ELSEWHERE`, nothing written; the message names the package that built it. Write another table. To remove the build's table, follow [Dropping a run's tables](materialization.md#dropping-a-runs-tables) on the serving API, not the admin API's table `DELETE`: its drop route refuses while a run still uses the table, but it sees only this server, so rule out other servers and readers first | #2459 |

### Response fields

| Field | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `cause` on a 503 `QUERY_RESOURCES_EXHAUSTED` body (REST), and in an MCP tool error's `details` | Absent: the one reason covered both a query that ran out of memory and one whose spill to disk a package sandbox refused | `memory` (DuckDB ran out of the memory available to the query, which the queries on one instance share, so a query that fits alone can get it; also when a spill outgrew the space it may use) or `spill_refused` (the query needed to spill to disk, and a package's sandboxed DuckDB may not), a stable set | Nothing required. A client that advises its user can branch on it. For either cause, retrying unchanged succeeds only if other queries were holding the memory (for a `memory` from a spill that outgrew its temp space, the spill space); otherwise narrow the query or ask the operator to raise the limit the message names | #2485 |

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

## 4. Check before you upgrade

1. **Find every `Host` the admin port** (`PUBLISHER_ADMIN_PORT`) **receives** other than `localhost`
   or a loopback address (behind a proxy that rewrites it, the rewritten name), and list their names,
   without a port or a trailing dot, in `admin.allowedHosts`
   ([section 3](#the-admin-listener)).
2. **Find DuckDB connections whose `setupSQL` begins a transaction** it does not end, where
   `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set, and end it ([section 3](#configuration-that-fails-at-load)).
3. **Update clients** for the values in [section 2](#2-api-clients-and-hosts). The `cause` field on a
   `QUERY_RESOURCES_EXHAUSTED` needs no client change.
