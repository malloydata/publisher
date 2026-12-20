// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   DEFAULT_BUILD_POOL_SIZE,
   DEFAULT_METADATA_STATEMENT_TIMEOUT_MS,
   DEFAULT_QUERY_POOL_SIZE,
} from "../../constants";
import {
   MAX_STATEMENT_TIMEOUT_MS,
   statementTimeoutFor,
} from "../../service/sessions/timeouts";
import { setting } from "../setting";
import { boolean, integer, number } from "../types";

/**
 * The session broker's settings (docs/database-sessions.md, Appendix A):
 * the defaults of every brokered connection's two pools, `query` and
 * `build`, and of its catalog connection, plus this process's total.
 * Postgres and SQL Server for now; other drivers keep their own pools.
 */
export const sessions = [
   setting({
      key: "sessions.queryPoolSize",
      type: integer({ min: 1 }),
      default: DEFAULT_QUERY_POOL_SIZE,
      description: "Sessions each connection's query pool holds.",
      notes: "The size of each Postgres or SQL Server connection's `query` pool: the most of its queries that hold a session at once in this server. Each connection also has a catalog connection, a second set of sessions on the same login that carries only its schema, catalog and collation reads and its connection tests, whose `query` pool takes the same size, so catalog reads never wait behind queries or builds. A connection's own `queryPoolSize` replaces it for that connection. A connection's sessions never count against another's, and nothing is shared per database: a database reached by N connections from R servers can hold up to N × R × (this + `sessions.buildPoolSize` + this) sessions, so size it with [the sizing rule](connections.md#sizing-database-sessions) under the database's `max_connections` and each role's `CONNECTION LIMIT`. When the pool is full a query waits up to `sessions.waitMs` in its queue, then fails with HTTP 503 `CONNECTION_POOL_EXHAUSTED`. Replaces `sessions.perDatabase` (and `postgres.poolMax`), which is ignored with a warning and not translated.",
   }),
   setting({
      key: "sessions.buildPoolSize",
      type: integer({ min: 1 }),
      default: DEFAULT_BUILD_POOL_SIZE,
      description: "Sessions each connection's build pool holds.",
      notes: "The size of each Postgres or SQL Server connection's `build` pool: the most sessions its materialization and extract builds hold at once in this server, apart from its queries. A federated build holds two, its DuckDB attach and its own statement, so a pool of 1 refuses one at once (`sessions-cap-too-small`), and at 2 a second federated build on the same connection waits. A connection's catalog connection opens no build sessions. A connection's own `buildPoolSize` replaces it for that connection.",
   }),
   setting({
      key: "sessions.total",
      type: integer({ min: 1 }),
      default: 64,
      description: "Most sessions this server opens across all databases.",
      notes: "The most database sessions this server holds open at once across every connection, catalog connections and DuckDB attaches included: the backstop above every connection's pools when a server holds many connections. A login that would cross it closes another connection's idle session first, or waits.",
   }),
   setting({
      key: "sessions.waitMs",
      // The longest timer the runtime keeps: a longer one fires at once.
      type: integer({ min: 1, max: 2_147_483_647 }),
      default: 10_000,
      description:
         "How long a caller waits for a database session before a 503, in ms.",
      notes: "How long a statement waits in its connection's pool queue for a session before it fails with HTTP 503 `CONNECTION_POOL_EXHAUSTED` and a `Retry-After`. An interactive caller's wait (a schema search, a `.sql()` read for an authoring compile); a package load's, publish's or bind's catalog read waits until its own deadline instead, and a materialization or extract build's statement as long as a build statement may run (`sessions.buildStatementTimeoutMs`, or without limit when that is `0`).",
      defaultText: "`10000` (10 s)",
   }),
   setting({
      key: "sessions.queueMax",
      type: integer({ min: 0 }),
      default: 100,
      description: "Callers that may wait per connection and pool.",
      notes: "How many callers may wait for a session in each pool of each connection (its `query` pool, its `build` pool, its catalog connection's `query` pool). One more fails at once with HTTP 503 `CONNECTION_POOL_EXHAUSTED`. `0` lets none wait.",
   }),
   setting({
      key: "sessions.idleMs",
      type: integer({ min: 0, max: 2_147_483_647 }),
      default: 10_000,
      description: "An idle database session closes after this, in ms.",
      notes: "How long a session may sit idle before it is closed, so an idle server holds no sessions. `0` closes a session as soon as it is given back.",
      defaultText: "`10000` (10 s)",
   }),
   setting({
      key: "sessions.maxLifetimeMs",
      type: integer({ min: 0 }),
      default: 1_800_000,
      description:
         "A database session closes at its next return after this, in ms.",
      notes: "A session is closed when it is given back after this long since it logged in, busy or not, so a failover or a credential rotation is picked up. `0` sets no limit.",
      defaultText: "`1800000` (30 min)",
   }),
   setting({
      key: "sessions.loginsPerSecond",
      type: number({ above: 0 }),
      default: 5,
      description: "New sessions a second per connection.",
      notes: 'The rate of the token bucket every login of one connection goes through; its catalog connection has a bucket of its own. A caller that finds no idle session and no token waits in the queue. A login that fails still spends its token, so a database that refuses logins is not asked faster than this. A connection with `pooler: "transaction"` logs in to its pooler once per statement and skips the bucket; its pools and the breaker still apply to it. A connection test\'s fresh login takes a token like any other, unless it is behind a transaction-mode pooler, where it logs in to the pooler as its statements do. The sessions a DuckDB attach opens itself are counted against a pool or `sessions.total`, not the bucket.',
   }),
   setting({
      key: "sessions.loginBurst",
      type: integer({ min: 1 }),
      default: 5,
      description: "Logins a connection may take at once above the rate.",
      notes: "The size of the login token bucket: how many logins one connection may take back to back before `sessions.loginsPerSecond` applies.",
   }),
   setting({
      key: "sessions.breaker",
      type: boolean(),
      default: true,
      description:
         "Lower a connection's pools when the database refuses a login.",
      notes: "When a database refuses a login for lack of connections (Postgres `53300`, which covers a role's `CONNECTION LIMIT`, or a pooler's refusal; SQL Server 17809, its `user connections` limit, or Azure SQL's 10928, 10929 or 10936), that connection's two pools drop, in proportion, to the sessions it has open now less one, at least one, and climb back by one with each login that succeeds or each 5 s cool-down that passes. Another connection to the same database is not lowered; it trips its own breaker if it meets the refusal too. For the 5 s after a refusal no login is tried: a caller only a new login could serve fails at once with `503 CONNECTION_POOL_EXHAUSTED`, `pool.cause` `breaker` and a `Retry-After` of the cool-down left, and one whose connection holds a session that can come free waits for it. `false` turns it off; a refused login then still holds the next one back for 1 s.",
   }),
   setting({
      key: "sessions.queryStatementTimeoutMs",
      // Postgres refuses a longer statement_timeout.
      type: integer({ min: 0, max: MAX_STATEMENT_TIMEOUT_MS }),
      default: (resolving) =>
         statementTimeoutFor(resolving.get("query.timeoutMs") as number),
      description:
         "statement_timeout of a database session lent to a query, in ms; 0 sets none.",
      notes: "The `statement_timeout` a session gets while it runs a query. By default 30 s less than {query.timeoutMs}, so the database cancels the statement first, which answers 504 as a timeout, like the route's own: 270 s at the default 300 s. Under 60 s it keeps half of {query.timeoutMs} instead, never less than 1 s or more than {query.timeoutMs}; at {query.timeoutMs} `0` (no timeout) it is `0` too. A request's own `timeoutMs` gets the same rule. A connection's own `statementTimeoutMilliseconds` wins when it is lower. On SQL Server, which has no server-side statement timeout, Publisher times the whole statement on the wall clock, from the session's lend to its return, whether its rows are still streaming or its reader has paused: at the deadline the statement fails with `ETIMEOUT`, which answers 504 as a timeout too, an attention cancels it on the server, and its session is closed. A SQL Server connection's own `requestTimeoutMs` wins when it is lower; one that sets none is not held to the connector's 10 min default. Set it to override; `0` sets none, leaving the connection's.",
      defaultText: "{query.timeoutMs} less 30 s",
   }),
   setting({
      key: "sessions.buildStatementTimeoutMs",
      // Postgres refuses a longer statement_timeout.
      type: integer({ min: 0, max: MAX_STATEMENT_TIMEOUT_MS }),
      default: 3_600_000,
      description:
         "statement_timeout of a database session lent to a build, in ms; 0 sets none.",
      notes: "The `statement_timeout` a session gets while it runs a materialization or extract build's statement. A statement past it is cancelled on the database, its session destroyed, and the build fails as a timed-out build does. A connection's `buildStatementTimeoutMs` replaces it for that connection, higher or lower; a connection's own `statementTimeoutMilliseconds` still wins when it is lower. `0` sets none.",
      defaultText: "`3600000` (60 min)",
   }),
   setting({
      key: "sessions.metadataStatementTimeoutMs",
      // Postgres refuses a longer statement_timeout.
      type: integer({ min: 0, max: MAX_STATEMENT_TIMEOUT_MS }),
      default: DEFAULT_METADATA_STATEMENT_TIMEOUT_MS,
      description:
         "statement_timeout of a database session lent to a catalog read, in ms; 0 sets none.",
      notes: "The `statement_timeout` a session gets while it runs a schema, catalog or collation read, or a connection test. Shorter than a query's, so a catalog read stuck on a busy database ends instead of holding its session. A connection's own `statementTimeoutMilliseconds` wins when it is lower. On SQL Server it is a wall-clock deadline on the whole statement, as for a query. `0` sets none, leaving the connection's.",
      defaultText: "`30000` (30 s)",
   }),
];
