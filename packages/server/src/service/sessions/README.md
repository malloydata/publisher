# Sessions

The **session broker**: one per process, owning every session Publisher opens
on a Postgres or SQL Server database it brokers. The connection is the unit
of isolation: sessions are pooled per connection, one connection's traffic
never waits on another's, and Publisher keeps no state per database. The
contract is [`docs/database-sessions.md`](../../../../../docs/database-sessions.md)
([§1 the rule](../../../../../docs/database-sessions.md#1-the-rule),
[§3 pools](../../../../../docs/database-sessions.md#3-per-connection-pools),
[§4 the catalog connection](../../../../../docs/database-sessions.md#4-the-catalog-connection),
[§6 DuckDB attaches](../../../../../docs/database-sessions.md#6-duckdb-attaches-and-federated-builds)).
In the server's domain model the broker sits beside the aggregate tree, not
in it: it stays keyed by connection, and the planned `ConnectionHandle` is
where its per-connection state would hang
([server-domain.md §5.5](../../../../../docs/design/server-domain.md#55-adjacent-designs-interfaces-only)).

## The model

**Identity.** A brokered connection is keyed by (role, environment, name)
(`connectionKey`). Its role is `user` (queries and builds), `catalog` (its
catalog connection: same login, catalog reads only) or `attach` (a DuckDB
connection's long-lived Postgres attach). Two connections to one database
hold separate pools.

**Member** (`BrokerMember`). What one connection registers
(`SessionBroker.register(MemberSpec)`): its `groupKey` (a digest of role,
credentials and setup; never logged), pool sizes, a `SessionDriver`, and
flags for a transaction-mode pooler (`reuse: false`), a connection test
(`probe`), an attach (`attach`) or a declaration for `/status` only
(`declared`). It hands out `acquire` (a `Lease` for one statement),
`withLease` (a session held across a callback), `reserve` (k slots for
something that opens its sessions itself) and `close`.

**Pools and generations.** Each connection has two pools, `query` and
`build`, each with a hard size and a FIFO queue, plus its own login token
bucket and refusal breaker. Sessions are grouped into generations by
`groupKey`: an edit that keeps the group keeps the pools; one that changes
it opens a new generation at once while the old drains, never cancelled.
`sessions.total` caps every session in the process. A caller who cannot be
served waits in its pool's bounded queue until its deadline, then fails
`CONNECTION_POOL_EXHAUSTED`. A refused login opens the breaker and lowers the
pool rather than retrying.

**Lane and scope** (`scope.ts`). A statement's purpose rides the async call
chain in an `AsyncLocalStorage` `SessionScope`, not through every driver
call: its lane (`query`, `metadata`, `build`; a lane picks the pool and the
session's settings), the path that sent it (`application_name`), its cancel
signal, its wait deadline (`waitUntil`: a load's, publish's or bind's own),
a build's reservations, and whether it already holds a session. A holder
asking for a second lease is `NestedSessionLeaseError`; a catalog read on a
user pool is `CatalogReadOnUserPoolError` (thrown in development and specs,
logged once in production, `instance.ts`).

**Drivers.** `SessionDriver<S>` is how a session opens, resets, takes a
lane's settings, is cancelled and closes. Postgres (`postgres_sessions.ts`):
reset is `ROLLBACK`, `DISCARD ALL`, then setup; `BrokeredPgPool` is the
`pg.Pool`-shaped facade Malloy's connector streams through. SQL Server
(`sqlserver_sessions.ts`): reset is TDS RESETCONNECTION; the statement timeout
is the driver's wall clock, and the lane goes in `CONTEXT_INFO`;
`BrokeredSqlServerPool` lends the broker's connections to mssql. Other
drivers keep their own pools.

**DuckDB attaches** (`duckdb_attach.ts`). DuckDB opens an attach's Postgres
sessions itself, so the broker counts them by reservation: a build's or
extract's attach reserves two `build` slots on the Postgres connection it
reads (the attach and the build's own statement); a DuckDB connection's
long-lived attach reserves under its own identity, held to `sessions.total`
only. A refusal is the finding `sessions-cap-too-small`
(`cap_findings.ts`, `cap_messages.ts`), reported on each package of the
environment.

**State and locks.** The broker is a module-level singleton
(`sessionBroker()`), made on first use; its limits are read from the
`sessions.*` settings on each use. Its state (connections, generations,
queues, buckets, breakers) is mutated synchronously on the event loop and
takes no ranked lock (§2.1 lists none for it). `/status` reads it through
`status()` and `connectionStatus()`; metrics through `gauges()`.

## Map

| File                    | Holds                                                                                                             |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `broker.ts`             | `SessionBroker`: members, generations, pools, queues, login buckets, breakers, `/status`                          |
| `instance.ts`           | The process's broker (`sessionBroker`) and its limits from settings                                               |
| `scope.ts`              | `SessionScope`, `Lane`, and the `with*` helpers that set a statement's lane, signal and deadline. Imports nothing |
| `postgres_sessions.ts`  | The Postgres `SessionDriver`, lane settings, group keys, `BrokeredPgPool`                                         |
| `sqlserver_sessions.ts` | The SQL Server `SessionDriver`, lane settings, group keys, `BrokeredSqlServerPool`                                |
| `duckdb_attach.ts`      | Reservations for DuckDB's Postgres attaches                                                                       |
| `cap_findings.ts`       | `sessions-cap-too-small` findings per environment                                                                 |
| `cap_messages.ts`       | That finding's code and words, shared by the broker and its findings                                              |
| `metrics.ts`            | The broker's telemetry, labelled by connection                                                                    |
| `timeouts.ts`           | `statementTimeoutFor`: a statement's database timeout from a query's timeout                                      |

## Seams

- **Imports:** `settings` (`instance.ts`, `postgres_sessions.ts`),
  `statement_cancel.ts`, `postgres_conninfo.ts`, `errors`, `logger`,
  `telemetry`, and the drivers (`pg`, `mssql`, `tedious`,
  `@malloydata/db-sqlserver`). Nothing of the environment, packages or
  versions.
- **Imported by:** `connection.ts` (registers members, the attach
  reservations, the cap findings), `sqlserver_connection.ts`,
  `environment_store.ts` (the broker for `/status`), `package.ts` (cap
  findings), `dialects/postgres.ts` (attach); `scope.ts` by every caller that
  sets a lane or deadline (`db_utils.ts`, `package_load_deadline.ts`,
  `extracts/describe_extract.ts`, and `materialization/run/` and
  `serve/collation/` for build and catalog reads); `timeouts.ts` by
  `run_model_query.ts` and `connection_config.ts`.
- **Rules:** a catalog read goes to the catalog connection, never a user
  pool; a holder never asks for a second lease.
