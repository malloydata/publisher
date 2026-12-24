# sessions

## Purpose

The **session broker**: one per process, owning every session Publisher opens
on a Postgres or SQL Server database it brokers. The connection is the unit
of isolation: sessions are pooled per connection, one connection's traffic
never waits on another's, and Publisher keeps no state per database.

The contract is [`docs/database-sessions.md`](../../../../../docs/database-sessions.md)
([§1 the rule](../../../../../docs/database-sessions.md#1-the-rule),
[§3 pools](../../../../../docs/database-sessions.md#3-per-connection-pools),
[§4 the catalog connection](../../../../../docs/database-sessions.md#4-the-catalog-connection),
[§5 admission and refusal](../../../../../docs/database-sessions.md#5-admission-the-queue-and-refusal),
[§6 DuckDB attaches](../../../../../docs/database-sessions.md#6-duckdb-attaches-and-federated-builds)).
In the server's domain model the broker sits beside the aggregate tree, not
in it: it stays keyed by connection
([server-domain.md §5.5](../../../../../docs/design/server-domain.md#55-adjacent-designs-interfaces-only)).

It does not build connections or hold their config (`service/connections/`),
and it does not manage DuckDB instances (`service/duckdb/`). Drivers other
than Postgres and SQL Server keep their own pools.

## Interface

**Public files:** `broker.ts`, `package_load_deadline.ts` and `scope.ts`.

The other files are reached today through allowlisted imports from
`service/connections/`, `service/package/` and `service/server_root/`.

- [`instance.ts`](./instance.ts): `sessionBroker()`, the process's broker.
  `service/connections/connection.ts` registers members on it;
  `service/server_root/environment_store.ts` reads `connectionStatus()` for
  `/status`.
- [`broker.ts`](./broker.ts): `SessionBroker.register(MemberSpec)` returns a
  `BrokerMember`; also `connectionStatus()`, `refusalsFor(environment)`,
  `forgetRefusedAttaches()`, `gauges()`, and the errors
  `NestedSessionLeaseError`, `CatalogReadOnUserPoolError`,
  `SessionsCapTooSmallError`.
- [`scope.ts`](./scope.ts): `withSessionScope`, `withSessionLane`,
  `inMetadataLane`, `withCancelSignal`, `withSessionWaitDeadline`,
  `withStatementDeadline`, `currentSessionScope`. Used by every caller that
  sets a lane, signal or deadline: `service/connections/`,
  `service/sessions/package_load_deadline.ts`, `service/extracts/`,
  `service/package/load/`, `service/query/query_timeout.ts`, and
  `service/materialization/run/` and `serve/collation/` for build and catalog
  reads.
- [`package_load_deadline.ts`](./package_load_deadline.ts):
  `withPackageLoadDeadline`, `packageLoadSignal`, `enterLoadPhase`,
  `commitLoad`, `waitUnlessAborted`, `withRequestLoadDeadline`: one deadline
  per package load. Used by `service/package/`, `service/versions/`,
  `service/environment/`, `service/server_root/`, `service/extracts/`,
  `service/materialization/run/`, `routes/`, `controller/` and the MCP
  `reload_package` tool.
- [`postgres_sessions.ts`](./postgres_sessions.ts): `postgresSessionDriver`,
  `postgresGroupKey`, `brokeredPgPool` / `BrokeredPgPool`,
  `declarePostgresConnection`. Used by `service/connections/connection.ts` and
  `service/materialization/run/orphan_statements.ts`.
- [`sqlserver_sessions.ts`](./sqlserver_sessions.ts): `sqlserverSessionDriver`,
  `sqlserverGroupKey`, `BrokeredSqlServerPool`. Used by
  `service/connections/sqlserver_connection.ts`.
- [`duckdb_attach.ts`](./duckdb_attach.ts): `reservePostgresAttach` and the
  attach-reservation helpers. Used by `service/connections/connection.ts` and
  `service/connections/types/postgres.ts`.
- [`cap_findings.ts`](./cap_findings.ts): `sessionCapFindingsOf` and the
  record/inherit helpers. Used by `service/connections/connection.ts` and
  `service/package/package.ts`.

## Domain model

**Identity.** A brokered connection is keyed by (environment, name, role)
(`connectionKey`). Its role is `user` (queries and builds), `catalog` (its
catalog connection: same login, catalog reads only) or `attach` (a DuckDB
connection's long-lived Postgres attach). Two connections to one database
hold separate pools.

**Member** (`MemberSpec`, `BrokerMember`). What one connection registers:
its `groupKey` (a digest of what makes its sessions unlike another's; never
logged), pool sizes, a `SessionDriver`, and flags for a transaction-mode
pooler (`reuse: false`), a connection test (`probe`), an attach (`attach`)
or a declaration for `/status` only (`declared`). The member hands out
`acquire` (a `Lease` for one statement), `withLease` (a session held across a
callback), `reserve` (k slots for something that opens its sessions itself,
returning a `Reservation`) and `close`.

**Pools and generations.** Each connection has two pools (`PoolClass`:
`query` and `build`), each with a hard size and a FIFO queue, plus its own
login token bucket and refusal breaker. Sessions are grouped into
generations by `groupKey`: an edit that keeps the group keeps the pools; one
that changes it opens a new generation while the old drains. The
`sessions.total` setting caps every session in the process. A caller who
cannot be served waits in its pool's bounded queue until its deadline, then
fails `CONNECTION_POOL_EXHAUSTED`. A refused login opens the breaker rather
than retrying.

**Lane and scope** ([`scope.ts`](./scope.ts)). A statement's purpose rides
the async call chain in an `AsyncLocalStorage` `SessionScope`, not through
every driver call: its `Lane` (`query`, `metadata`, `build`; a lane picks the
pool and the session's settings), the path that sent it (Postgres
`application_name`), its cancel signal, its wait deadline (`waitUntil`), a
build's reservations, and whether it already holds a session. A holder asking
for a second lease is `NestedSessionLeaseError`; a catalog read on a user
pool is `CatalogReadOnUserPoolError`. Both throw in development and tests and
are logged in production (the nesting policy set in `instance.ts`).

**Drivers.** `SessionDriver<S>` is how a session opens, resets, takes a
lane's settings, is cancelled and closes. Postgres: reset is `ROLLBACK`,
`DISCARD ALL`, then setup; `BrokeredPgPool` is the `pg.Pool`-shaped facade
Malloy's connector streams through. SQL Server: reset is TDS
RESETCONNECTION, the lane goes in `CONTEXT_INFO`, and `BrokeredSqlServerPool`
lends the broker's connections to mssql.

**DuckDB attaches.** DuckDB opens an attach's Postgres sessions itself, so
the broker counts them by reservation: a build's or extract's attach
reserves `build` slots on the Postgres connection it reads; a DuckDB
connection's long-lived attach reserves under its own identity, held to
`sessions.total` only. A refusal is the finding `sessions-cap-too-small`
([`cap_findings.ts`](./cap_findings.ts), [`cap_messages.ts`](./cap_messages.ts)),
reported on each package of the environment.

## Architecture

| File                                               | Holds                                                                                 |
| -------------------------------------------------- | ------------------------------------------------------------------------------------- |
| [`broker.ts`](./broker.ts)                         | `SessionBroker`: members, generations, pools, queues, login buckets, breakers, status |
| [`instance.ts`](./instance.ts)                     | The process's broker (`sessionBroker`) and its limits from settings                   |
| [`scope.ts`](./scope.ts)                           | `SessionScope`, `Lane`, the `with*` helpers. Imports only `node:async_hooks`          |
| [`postgres_sessions.ts`](./postgres_sessions.ts)   | The Postgres `SessionDriver`, lane settings, group keys, `BrokeredPgPool`             |
| [`sqlserver_sessions.ts`](./sqlserver_sessions.ts) | The SQL Server `SessionDriver`, lane settings, group keys, `BrokeredSqlServerPool`    |
| [`duckdb_attach.ts`](./duckdb_attach.ts)           | Reservations for DuckDB's Postgres attaches                                           |
| [`cap_findings.ts`](./cap_findings.ts)             | `sessions-cap-too-small` findings per environment                                     |
| [`cap_messages.ts`](./cap_messages.ts)             | That finding's code and words, shared by the broker and its findings                  |
| [`metrics.ts`](./metrics.ts)                       | The broker's telemetry, labelled by connection                                        |

**Concurrency and state.** The broker is a module-level singleton made on
first use; its limits are read from the `sessions.*` settings on each use.
Its state (connections, generations, queues, buckets, breakers) is mutated
synchronously on the event loop and takes no ranked lock (the ranks in
`service/locks/` list none for it). It touches no persistent store.

**Dependencies in:** `settings` (including `settings/registry/timeouts.ts`
for the SQL Server request timeout), `settings/external`,
`service/connections/statement_cancel.ts` and `postgres_conninfo.ts`,
`errors`, `logger`, `telemetry`, `error_code`, and the drivers (`pg`,
`mssql`, `tedious`, `@malloydata/db-sqlserver`). Nothing of the
environment, packages or versions.

**Dependencies out:** `service/connections/`, `service/package/`,
`service/server_root/`, `service/core/`, `service/extracts/`,
`service/query/` and `service/materialization/` (see Interface).

**Rules:** a catalog read goes to the catalog connection, never a user pool;
a holder never asks for a second lease.

## Where to start reading

1. [`docs/database-sessions.md`](../../../../../docs/database-sessions.md): the contract.
2. [`scope.ts`](./scope.ts): how a statement's lane and deadline travel.
3. [`broker.ts`](./broker.ts): `MemberSpec`, `BrokerMember`, then `SessionBroker.register`.
4. [`postgres_sessions.ts`](./postgres_sessions.ts): one concrete driver.
