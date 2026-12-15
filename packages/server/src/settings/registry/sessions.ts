// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   DEFAULT_METADATA_STATEMENT_TIMEOUT_MS,
   DEFAULT_SESSIONS_PER_DATABASE,
} from "../../constants";
import {
   MAX_STATEMENT_TIMEOUT_MS,
   statementTimeoutFor,
} from "../../service/sessions/timeouts";
import { setting } from "../setting";
import { boolean, integer, number } from "../types";

/**
 * The session broker's settings (docs/database-sessions.md, Appendix A): one
 * budget of database sessions per database, shared by every connection, lane
 * and path that opens one there. Postgres and SQL Server for now; other
 * drivers keep their own pools.
 */
export const sessions = [
   setting({
      key: "sessions.perDatabase",
      type: integer({ min: 1 }),
      default: DEFAULT_SESSIONS_PER_DATABASE,
      description: "Most sessions this server opens on one database.",
      notes: "The most sessions this server holds open on one Postgres or SQL Server database (host, port and database name; for SQL Server, the instance name in place of the port when one is set, and the database name folded to lower case; behind an SSH tunnel, the database at the far end), across every connection, environment, lane and path that reaches it: queries, schema and catalog reads, connection tests, builds, a DuckDB connection's attached Postgres database (one session each, room for one from a cap of 5) and a build's or an extract's DuckDB attach (one session each, with its own statement beside it: a federated build needs a cap of at least 4). Not counted yet: a DuckLake catalog's in Postgres (at most 2 each when DuckDB takes that cap, else DuckDB's own pool, logged), the admin API's catalog lock, and each admin catalog read running at once (one each); budget them beside it. A connection's `sessionLimit` lowers it for its database, and the lowest among the connections that share a database wins. When every session is busy a caller waits up to `sessions.waitMs` in a queue, then fails with HTTP 503 `CONNECTION_POOL_EXHAUSTED`. Size it with [the sizing rule](connections.md#sizing-the-session-budget): this cap times the servers that reach the database, plus headroom, under the database's `max_connections`. Replaces `postgres.poolMax`, which was per connection and is read as this setting, deprecated, and SQL Server's driver pool of 4 per connection.",
      aliases: {
         env: ["PUBLISHER_POSTGRES_POOL_MAX"],
         flags: ["--postgres-pool-max"],
         file: ["postgres.poolMax"],
      },
   }),
   setting({
      key: "sessions.total",
      type: integer({ min: 1 }),
      default: 64,
      description: "Most sessions this server opens across all databases.",
      notes: "The most database sessions this server holds open at once across every database. A login that would cross it closes another database's idle session first, or waits.",
   }),
   setting({
      key: "sessions.waitMs",
      // The longest timer the runtime keeps: a longer one fires at once.
      type: integer({ min: 1, max: 2_147_483_647 }),
      default: 10_000,
      description:
         "How long a caller waits for a database session before a 503, in ms.",
      notes: "How long a statement waits in the queue for a session of its database before it fails with HTTP 503 `CONNECTION_POOL_EXHAUSTED` and a `Retry-After`. A package load's schema read that waits it out stops the load with the same `503 CONNECTION_POOL_EXHAUSTED`.",
      defaultText: "`10000` (10 s)",
   }),
   setting({
      key: "sessions.queueMax",
      type: integer({ min: 0 }),
      default: 100,
      description: "Callers that may wait per database and lane.",
      notes: "How many callers may wait for a session per database and lane. One more fails at once with HTTP 503 `CONNECTION_POOL_EXHAUSTED`. `0` lets none wait.",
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
      description: "New sessions a second per database.",
      notes: 'The rate of the token bucket every login to one database goes through. A caller that finds no idle session and no token waits in the queue. A login that fails still spends its token, so a database that refuses logins is not asked faster than this. A connection with `pooler: "transaction"` logs in to its pooler once per statement and skips the bucket; the cap and the breaker still apply to it. A connection test\'s fresh login takes a token like any other, unless it is behind a transaction-mode pooler, where it logs in to the pooler as its statements do. The sessions a DuckDB attach opens itself are counted against the cap, not the bucket.',
   }),
   setting({
      key: "sessions.loginBurst",
      type: integer({ min: 1 }),
      default: 5,
      description: "Logins a database may take at once above the rate.",
      notes: "The size of the login token bucket: how many logins one database may take back to back before `sessions.loginsPerSecond` applies.",
   }),
   setting({
      key: "sessions.statementsPerDatabase",
      type: integer({ min: 1 }),
      description: "Statements in flight per database.",
      notes: "The most statements the broker lends a session for in flight on one database at once; the sessions a DuckDB attach opens itself, and a federated build's own statements under its attach's reservation, are not held to it (an in-warehouse build's are). A Postgres session runs one statement at a time, so this binds only when it is set below the session cap. Separately, at most 2 catalog statements (the `metadata` lane) run at once per database, whatever this is.",
      defaultText: "the database's session cap",
   }),
   setting({
      key: "sessions.breaker",
      type: boolean(),
      default: true,
      description: "Lower a database's session cap when it refuses a login.",
      notes: "When a database refuses a login for lack of connections (Postgres `53300`, which covers a role's `CONNECTION LIMIT`, or a pooler's refusal; SQL Server 17809, its `user connections` limit, or Azure SQL's 10928, 10929 or 10936), its effective cap drops to the sessions open now less one, at least one, and climbs back by one with each login that succeeds or each 5 s cool-down that passes. For the 5 s after a refusal no login is tried: a caller only a new login could serve fails at once with `503 CONNECTION_POOL_EXHAUSTED`, `pool.cause` `breaker` and a `Retry-After` of the cool-down left, and one whose connection holds a session that can come free waits for it. `false` turns it off; a refused login then still holds the next one back for 1 s.",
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
         "statement_timeout of a database session lent to a catalog read, and the deadline of a Postgres or SQL Server connection test, in ms; 0 sets none.",
      notes: "The `statement_timeout` a session gets while it runs a schema, catalog or collation read. Shorter than a query's, so a catalog read stuck on a busy database ends instead of holding its session. A connection's own `statementTimeoutMilliseconds` wins when it is lower. On SQL Server it is a wall-clock deadline on the whole statement, as for a query. It also bounds a Postgres or SQL Server connection test: one that has not answered by then fails, and its statement is cancelled on the database. `0` sets none, leaving the connection's.",
      defaultText: "`30000` (30 s)",
   }),
];
