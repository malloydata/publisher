// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SQL Server under the session broker (docs/database-sessions.md §11): how a
 * session logs in, is reset, takes a lane's settings and is cancelled
 * ({@link sqlserverSessionDriver}), and the `mssql.ConnectionPool` Malloy's
 * `SQLServerConnection` sends every request through
 * ({@link BrokeredSqlServerPool}), whose connections the broker lends.
 *
 * A session is one tedious connection. mssql's own pool (tarn, `min` 0, `max`
 * 4 per connection) is never built: an mssql `Request` asks its parent pool to
 * `acquire` a connection and `release` it after, and this pool answers both
 * from the broker, so every statement is admitted by lane under the
 * database's one cap.
 *
 * What SQL Server does differently from Postgres:
 *
 * - **The reset** is tedious's `Connection.reset()`: the next batch carries
 *   the TDS RESETCONNECTION flag, which runs `sp_reset_connection` on the
 *   server, then tedious's own login `SET` options. Measured on SQL Server
 *   2022 (the gated spec below): it rolls back an open transaction, drops the
 *   session's temporary tables, and resets `SET` options (`LOCK_TIMEOUT`,
 *   `XACT_ABORT`, `DATEFIRST`), the isolation level, `CONTEXT_INFO` and
 *   `SESSION_CONTEXT`. It does not log in again, so the login, its database
 *   and its security context stay; a reset the server refuses (a session
 *   left inside `EXECUTE AS` or an application role fails it, 596) closes
 *   the session, and the next caller logs in afresh. mssql's pool never
 *   resets a connection it
 *   hands on; Malloy's connector instead sends its `SET` options and the
 *   connection's `setupSQL` ahead of every batch, which it still does.
 * - **The statement timeout** is the client's: SQL Server has no server-side
 *   one, and tedious's own `requestTimeout` stops its timer at the first
 *   packet of the answer, so it bounds only the wait for the first row. A
 *   lent session's timeout is its lane's (the lower of the lane's and the
 *   connection's own), timed by this driver on the wall clock from the lend
 *   to the session's return: when it passes, the statement in flight fails
 *   `ETIMEOUT` and an attention stops it on the server, however many rows it
 *   has sent and whether or not its reader is paused, and the session is
 *   destroyed.
 * - **Cancel** is the same attention (`Connection.cancel()`): the session is
 *   destroyed after any cancel, the broker's, Malloy's own (an abort, or a
 *   stream it stops reading at its row limit) or a timeout, as the design's
 *   reset rule says. An attention inside an explicit transaction leaves the
 *   transaction open (measured), which only a reset or a close would end.
 * - **The application name** is a login property (`program_name` in
 *   `sys.dm_exec_sessions`), fixed for the session's life, so every session
 *   logs in as `malloy-publisher` and the lane and path go in `CONTEXT_INFO`
 *   as each session is lent, which `sys.dm_exec_sessions.context_info` and
 *   `sys.dm_exec_requests.context_info` show.
 * - **Read-only** has no session setting: `ApplicationIntent=ReadOnly` is a
 *   login property that routes to an availability group's readable secondary,
 *   a different server with its own limits and replica lag, so it is not
 *   used. A catalog read gets `SET LOCK_TIMEOUT` only.
 */

import mssql from "mssql";
import { Request as TdsRequest, RequestError } from "tedious";
import { logger } from "../../logger";
// MALLOY-GAP(unfiled): db-sqlserver's index exports no driverConfig, the one
// translation of its configuration into mssql's; read from its module so the
// broker's logins are configured exactly as the connector's own pool was.
import {
   driverConfig,
   type SQLServerConfiguration,
} from "@malloydata/db-sqlserver/dist/sqlserver_connection.js";
import type { BrokerMember, Lease, SessionDriver } from "./broker";
import { sessionBroker } from "./instance";
import {
   laneStatementTimeoutMs,
   lowerTimeout,
   METADATA_LOCK_TIMEOUT_MS,
} from "./postgres_sessions";
import { currentSessionScope, type Lane } from "./scope";
import { MAX_STATEMENT_TIMEOUT_MS } from "../../settings/registry/timeouts";

/** The tedious connection a session is: the members this module uses. */
export interface TdsConnection {
   config: { options: { requestTimeout?: number } };
   closed?: boolean;
   hasError?: boolean;
   execSqlBatch(request: TdsRequest): void;
   reset(callback: (err?: Error | null) => void): void;
   cancel(): boolean;
   close(): void;
   on(event: string, listener: (...args: unknown[]) => void): unknown;
   removeListener(
      event: string,
      listener: (...args: unknown[]) => void,
   ): unknown;
   /** The request in flight, if any (tedious's own field). */
   request?: TdsRequest;
   /** tedious's one path for every request it sends; wrapped to see each cancel. */
   makeRequest?: (request: TdsRequest, ...rest: unknown[]) => unknown;
}

/** One SQL Server session: its connection, and what happened to it. */
export interface SqlServerSession {
   connection: TdsConnection;
   broken: boolean;
   closed: boolean;
   /** A request on it was cancelled (an attention sent): it is destroyed at its return. */
   cancelled: boolean;
   /** The request it runs now, settled when that request completes. */
   inFlight?: Promise<void>;
   /** The request timeout the connection itself sets, which wins over a lane's only when lower; 0 is none. */
   ownRequestTimeoutMs: number;
   /** The wall-clock deadline of the statement it is lent for, while lent. */
   deadline?: ReturnType<typeof setTimeout>;
   /** That deadline as a time, read as rows arrive, and its length. */
   deadlineAt?: number;
   deadlineMs?: number;
}

/**
 * How long a login's connect may take (tedious's `connectTimeout`): the
 * driver's own default, kept, and set here so it is never left unset.
 */
export const SQLSERVER_CONNECT_TIMEOUT_MS = 15_000;

/**
 * How long a cancel waits for the server's attention acknowledgement before
 * the session is closed anyway: tedious's own `cancelTimeout` (5 s), after
 * which it ends the connection itself, and a margin.
 */
const CANCEL_WAIT_MS = 6_000;

/** What every session's login names itself (`program_name`). */
export const SQLSERVER_APPLICATION_NAME = "malloy-publisher";

/**
 * SQL Server's errors for a login refused for lack of room:
 *
 * - 17809, "Could not connect because the maximum number of '%d' user
 *   connections has already been reached" (the `user connections` option);
 * - 10928, "Resource ID: %d. The %s limit for the database is %d and has been
 *   reached" (Azure SQL Database: sessions, resource 2, or workers, 1);
 * - 10929, "Resource ID: %d. The %s minimum guarantee is %d, maximum limit is
 *   %d ... However, the server is currently too busy to support requests
 *   greater than %d for this database" (Azure SQL Database);
 * - 10936, "Resource ID: %d. The request limit for the elastic pool is %d and
 *   has been reached" (an Azure SQL elastic pool).
 *
 * Not 40501 (the service is busy) or 40613 (the database is unavailable),
 * which are not about this server's sessions, nor a login failed for its
 * credentials (18456).
 *
 * A known consequence of reading a hang-up as 17809 ({@link
 * isRefusedSqlServerLogin}): any `Connection lost` during a later login opens
 * the breaker, a failover's included. It then holds logins back for its
 * cool-down, which is no harm to a database that is failing over.
 */
export const REFUSAL_ERROR_NUMBERS: ReadonlySet<number> = new Set([
   17809, 10928, 10929, 10936,
]);

const REFUSED_LOGIN = [
   /maximum number of '\d+' user connections has already been reached/,
   /^Resource ID ?: ?\d+\. The .* limit .* has been reached/,
   /^Resource ID ?: ?\d+\. .* the server is currently too busy/,
];

/**
 * Errors a login may fail with while Azure SQL is unavailable or out of
 * room, not for its credentials: tedious retries these itself (its own
 * transient list, plus 10936), and a login that still fails with one carries
 * it as its `number`, so it is never read as rejected credentials
 * (`driver_errors.ts`).
 */
export const UNAVAILABLE_LOGIN_ERROR_NUMBERS: ReadonlySet<number> = new Set([
   40197, 40501, 40613, 10928, 10929, 10936,
]);

/** The server error numbers a failed login was sent, on the error it failed with. */
const LOGIN_ERROR_NUMBERS = Symbol("publisher.sqlserverLoginErrorNumbers");

/** The errors `error` wraps, outermost first: mssql's `originalError`, a `cause`, an AggregateError's members. */
function errorChain(error: unknown): Record<string, unknown>[] {
   const out: Record<string, unknown>[] = [];
   const queue: unknown[] = [error];
   while (queue.length > 0 && out.length < 16) {
      const current = queue.shift();
      if (typeof current !== "object" || current === null) continue;
      const e = current as Record<string, unknown>;
      out.push(e);
      queue.push(e.originalError, e.cause);
      if (Array.isArray(e.errors)) queue.push(...(e.errors as unknown[]));
   }
   return out;
}

/**
 * Whether a failed login was SQL Server refusing it for lack of room: one of
 * {@link REFUSAL_ERROR_NUMBERS}, by the number the server sent or its
 * message. And, for a database this connection has logged in to before, the
 * server closing the socket during the login: SQL Server answers 17809 that
 * way (measured on SQL Server 2022: the client sees `Connection lost -
 * socket hang up`, and the number is only in the server's error log). Never
 * for a connection that has not logged in yet, whose hang-up is a
 * configuration to report, not a cap to lower.
 */
export function isRefusedSqlServerLogin(
   error: unknown,
   loggedInBefore = false,
): boolean {
   for (const e of errorChain(error)) {
      const numbers = e[LOGIN_ERROR_NUMBERS as unknown as string];
      if (
         Array.isArray(numbers) &&
         numbers.some((n) => REFUSAL_ERROR_NUMBERS.has(n as number))
      ) {
         return true;
      }
      if (typeof e.number === "number" && REFUSAL_ERROR_NUMBERS.has(e.number))
         return true;
      const message = typeof e.message === "string" ? e.message : "";
      if (REFUSED_LOGIN.some((pattern) => pattern.test(message))) return true;
      if (
         loggedInBefore &&
         e.code === "ESOCKET" &&
         /^Connection lost\b/.test(message)
      ) {
         return true;
      }
   }
   return false;
}

/** `malloy-publisher/<lane>/<path>` as `CONTEXT_INFO` takes it: at most 128 bytes, hex. */
export function contextInfo(lane: Lane, path: string): string {
   const clean = path.replace(/[^A-Za-z0-9_.:/-]/g, "_");
   // A catalog read runs on the catalog connection, and is named so.
   const name = lane === "metadata" ? "catalog" : lane;
   const text = `${SQLSERVER_APPLICATION_NAME}/${name}/${clean}`.slice(0, 128);
   return `0x${Buffer.from(text, "ascii").toString("hex")}`;
}

/** The settings a session takes as it is lent to `lane`, as one batch. */
export function laneSettingsBatch(lane: Lane, path: string): string {
   const parts = [`SET CONTEXT_INFO ${contextInfo(lane, path)}`];
   if (lane === "metadata") {
      parts.push(`SET LOCK_TIMEOUT ${METADATA_LOCK_TIMEOUT_MS}`);
   }
   return parts.join("; ") + ";";
}

/**
 * The request timeout of a session lent to `lane`; 0 is none. A query's own
 * timeout, from its request, replaces the query lane's.
 */
export function laneRequestTimeoutMs(
   lane: Lane,
   ownRequestTimeoutMs: number,
   requestStatementTimeoutMs?: number,
): number {
   const laneTimeout =
      lane === "query" && requestStatementTimeoutMs !== undefined
         ? requestStatementTimeoutMs
         : laneStatementTimeoutMs(lane);
   // A timer past the runtime's longest fires at once: never more than it,
   // the same bound Postgres's statement_timeout takes.
   return Math.min(
      lowerTimeout(laneTimeout, ownRequestTimeoutMs),
      MAX_STATEMENT_TIMEOUT_MS,
   );
}

/**
 * The statement in flight on `session` ran past its lane's timeout: fail it
 * as tedious fails its own timeout (`ETIMEOUT`), send the attention that
 * stops it on the server, and mark the session for destruction. With no
 * statement in flight the session is only marked.
 */
function expireStatement(session: SqlServerSession, ms: number): void {
   clearDeadline(session);
   session.cancelled = true;
   const request = session.connection.request as
      | (TdsRequest & { canceled?: boolean; error?: Error })
      | undefined;
   if (!request || request.canceled) return;
   const timedOut = new RequestError(
      `Timeout: Request failed to complete in ${ms}ms`,
      "ETIMEOUT",
   );
   request.error = timedOut;
   deadlineErrors.set(request, timedOut);
   try {
      session.connection.cancel();
   } catch {
      // The connection already ended: it is destroyed at its return.
   }
}

/**
 * Each request this driver ended at its deadline, and the error it ended
 * with. tedious answers an acknowledged attention with `request.error`, but
 * one whose acknowledgement never came with its own `Failed to cancel
 * request`, which is no statement timeout: the request's callback is given
 * this error instead, so the caller sees the timeout either way (a query
 * answers 504).
 */
const deadlineErrors = new WeakMap<object, Error>();

function clearDeadline(session: SqlServerSession): void {
   clearTimeout(session.deadline);
   session.deadline = undefined;
   session.deadlineAt = undefined;
   session.deadlineMs = undefined;
}

/**
 * The deadline, read as a row arrives. A result read as fast as it comes
 * can keep the event loop in its microtasks, where no timer fires (measured:
 * a cross join read in a loop held it for minutes), so the timer alone does
 * not bound it; the rows themselves do.
 */
function checkDeadline(session: SqlServerSession): void {
   const at = session.deadlineAt;
   if (at !== undefined && Date.now() >= at) {
      expireStatement(session, session.deadlineMs ?? 0);
   }
}

/**
 * Give `session` its lane's settings and its statement's deadline: what the
 * broker's lend does for a reused session, and a connection test's pool does
 * itself for its own, which the broker lends without settings.
 */
export async function lendToLane(
   session: SqlServerSession,
   lane: Lane,
   path: string,
   statementTimeoutMs?: number,
): Promise<void> {
   const timeout = laneRequestTimeoutMs(
      lane,
      session.ownRequestTimeoutMs,
      statementTimeoutMs,
   );
   // tedious's own timer, which ends at the first packet of the answer.
   session.connection.config.options.requestTimeout = timeout;
   await runBatch(session.connection, laneSettingsBatch(lane, path));
   // The whole statement's, from here to the session's return.
   clearDeadline(session);
   if (timeout > 0) {
      session.deadlineAt = Date.now() + timeout;
      session.deadlineMs = timeout;
      session.deadline = setTimeout(
         () => expireStatement(session, timeout),
         timeout,
      );
      (session.deadline as { unref?: () => void }).unref?.();
   }
}

/** Run `sql` as one batch on `connection`. */
function runBatch(connection: TdsConnection, sql: string): Promise<void> {
   return new Promise((resolve, reject) => {
      connection.execSqlBatch(
         new TdsRequest(sql, (err) => (err ? reject(err) : resolve())),
      );
   });
}

export interface SqlServerSessionSpec {
   /**
    * Log in: one tedious connection. `observe` is given the connection before
    * the server answers, so the numbers of the errors it sends are heard.
    */
   connect(
      observe: (connection: TdsConnection) => void,
   ): Promise<TdsConnection>;
   /** The connection's own request timeout ({@link ownRequestTimeoutMs}); 0 is none. */
   requestTimeoutMs: number;
   /** Replaces {@link SQLSERVER_LOGIN_DEADLINE_MS} (a spec's). */
   loginDeadlineMs?: number;
}

/**
 * The most one login may take, tedious's own retries included, before its
 * connection is closed: under the broker's login deadline (35 s), so the
 * login has ended by the time the broker frees its slot. tedious restarts its
 * 15 s connect timeout for each of its retries, so without this a login
 * retried on 40613 could still be running after the broker gave its slot to
 * another. Fixed, not a setting.
 */
export const SQLSERVER_LOGIN_DEADLINE_MS = 30_000;

/** The broker's driver for one SQL Server connection's sessions. */
export function sqlserverSessionDriver(
   spec: SqlServerSessionSpec,
): SessionDriver<SqlServerSession> {
   // A hang-up during a login is a refusal only once a login has worked.
   let loggedInBefore = false;
   return {
      async open() {
         // The numbers the server sent in this login's last attempt: tedious
         // retries a transient refusal, and an earlier attempt's number must
         // not stand for the last one's (40613, then 18456, is a password).
         const numbers: number[] = [];
         const hear = (token: unknown) => {
            const n = (token as { number?: unknown } | undefined)?.number;
            if (typeof n === "number") numbers.push(n);
         };
         const retried = () => {
            numbers.length = 0;
         };
         let heard: TdsConnection | undefined;
         let connection: TdsConnection;
         const deadlineMs = spec.loginDeadlineMs ?? SQLSERVER_LOGIN_DEADLINE_MS;
         let timer: ReturnType<typeof setTimeout> | undefined;
         let timedOut = false;
         try {
            const loggingIn = spec.connect((c) => {
               heard = c;
               c.on("errorMessage", hear);
               c.on("retry", retried);
            });
            // Past the deadline the login is closed, its retries with it,
            // and one that answers anyway is closed as it does.
            loggingIn.then(
               (late) => {
                  if (timedOut) late.close();
               },
               () => undefined,
            );
            connection = await Promise.race([
               loggingIn,
               new Promise<never>((_, reject) => {
                  timer = setTimeout(() => {
                     timedOut = true;
                     reject(
                        Object.assign(
                           new Error(
                              `The SQL Server login did not finish within ${deadlineMs / 1000} s`,
                           ),
                           { name: "ConnectionError", code: "ETIMEOUT" },
                        ),
                     );
                     // After the rejection, so the race answers with it, not
                     // with the close's own error.
                     try {
                        heard?.close();
                     } catch {
                        // Already closing.
                     }
                  }, deadlineMs);
                  (timer as { unref?: () => void }).unref?.();
               }),
            ]);
         } catch (err) {
            if (typeof err === "object" && err !== null) {
               Object.defineProperty(err, LOGIN_ERROR_NUMBERS, {
                  value: numbers,
                  enumerable: false,
               });
               // tedious keeps no number on a login error: give it the one
               // that says the database was unavailable, not the password.
               const unavailable = numbers.find((n) =>
                  UNAVAILABLE_LOGIN_ERROR_NUMBERS.has(n),
               );
               const e = err as { number?: unknown };
               if (unavailable !== undefined && e.number === undefined) {
                  Object.defineProperty(err, "number", {
                     value: unavailable,
                     enumerable: true,
                     configurable: true,
                     writable: true,
                  });
               }
            }
            throw err;
         } finally {
            clearTimeout(timer);
            heard?.removeListener("errorMessage", hear);
            heard?.removeListener("retry", retried);
         }
         loggedInBefore = true;
         const session: SqlServerSession = {
            connection,
            broken: false,
            closed: false,
            cancelled: false,
            ownRequestTimeoutMs: spec.requestTimeoutMs,
         };
         // Settles the request in flight when the connection ends under it.
         let settleInFlight: (() => void) | undefined;
         connection.on("end", () => {
            session.broken = true;
            settleInFlight?.();
         });
         connection.on("error", () => {
            session.broken = true;
         });
         // Every request tedious sends goes through makeRequest: see each
         // one's cancel (an attention), whoever sent it, and its end.
         const make = connection.makeRequest;
         if (typeof make === "function") {
            connection.makeRequest = function (request, ...rest) {
               const r = request as unknown as {
                  callback?: (err?: Error | null, ...more: unknown[]) => void;
               };
               const answer = r.callback;
               if (typeof answer === "function") {
                  r.callback = function (err, ...more) {
                     const expired = err
                        ? deadlineErrors.get(request)
                        : undefined;
                     return answer.call(this, expired ?? err, ...more);
                  };
               }
               request.once("cancel", () => {
                  session.cancelled = true;
               });
               request.on("row", () => checkDeadline(session));
               session.inFlight = new Promise<void>((resolve) => {
                  settleInFlight = resolve;
                  request.once("requestCompleted", () => resolve());
               });
               return make.call(this, request, ...rest);
            };
         }
         return session;
      },
      async reset(session) {
         clearDeadline(session);
         // sp_reset_connection rides on tedious's login SET options, sent
         // now as their own batch with the RESETCONNECTION flag.
         await new Promise<void>((resolve, reject) => {
            session.connection.reset((err) => (err ? reject(err) : resolve()));
         });
      },
      lend: (session, lane, path, options) =>
         lendToLane(session, lane, path, options?.statementTimeoutMs),
      async cancel(session) {
         const inFlight = session.inFlight;
         try {
            if (!session.connection.cancel()) return;
         } catch {
            return;
         }
         if (!inFlight) return;
         // The attention's acknowledgement, or tedious's own cancelTimeout
         // ending the connection, settles it; the margin is a backstop.
         let timer: ReturnType<typeof setTimeout> | undefined;
         await Promise.race([
            inFlight,
            new Promise<void>((resolve) => {
               timer = setTimeout(resolve, CANCEL_WAIT_MS);
               (timer as { unref?: () => void }).unref?.();
            }),
         ]);
         clearTimeout(timer);
      },
      close(session) {
         clearDeadline(session);
         if (session.closed) return;
         session.closed = true;
         try {
            session.connection.close();
         } catch {
            // Already closing: nothing to do.
         }
      },
      broken: (session) =>
         session.broken ||
         session.closed ||
         session.connection.closed === true ||
         session.connection.hasError === true,
      isRefusal: (error) => isRefusedSqlServerLogin(error, loggedInBefore),
   };
}

/** mssql's driver config, as `driverConfig` and the pool's constructor leave it. */
type MssqlConfig = mssql.config & {
   beforeConnect?: (connection: unknown) => void;
   options?: mssql.IOptions & {
      instanceName?: string;
      appName?: string;
   };
};

/** Each distinct login seen, by its parts, to its group key, while its group lives. */
const groupKeys = new Map<string, string>();
const groupParts = new Map<string, string>();
let groupKeyCount = 0;

/** What makes two connections' sessions interchangeable: an opaque key, never logged. */
export function sqlserverGroupKey(config: MssqlConfig): string {
   // Everything the login is made of (server, credentials, encryption,
   // database, timeouts); not the pool, which the broker replaces, nor
   // setupSQL, which Malloy sends ahead of every batch.
   const { pool: _pool, beforeConnect: _hook, ...login } = config;
   void _pool;
   void _hook;
   const parts = JSON.stringify(login);
   // Numbered, never hashed, as for Postgres: no digest of a password is made.
   let key = groupKeys.get(parts);
   if (key === undefined) {
      key = `mssql-group-${++groupKeyCount}`;
      groupKeys.set(parts, key);
      groupParts.set(key, parts);
   }
   return key;
}

/** Forget a group's key once the broker retired it. */
export function retireSqlServerGroupKey(key: string): void {
   const parts = groupParts.get(key);
   if (parts === undefined) return;
   groupParts.delete(key);
   groupKeys.delete(parts);
}

/** How many group keys are held now (a spec's). */
export function sqlserverGroupKeyCount(): number {
   return groupKeys.size;
}

/**
 * The request timeout the connection itself sets (`requestTimeoutMs`, or a
 * connection string's `Request Timeout`), or 0 (none) when it sets none. The
 * connector's own default of 10 min is not one: a lane's timeout governs
 * then, so a query may run to the `timeoutMs` it asked for, up to
 * `query.maxTimeoutMs`, and a build to its 60 min, as on Postgres.
 */
export function ownRequestTimeoutMs(config: SQLServerConfiguration): number {
   if (config.connectionString !== undefined) {
      try {
         const parsed = (
            mssql.ConnectionPool as unknown as {
               parseConnectionString(text: string): { requestTimeout?: number };
            }
         ).parseConnectionString(config.connectionString);
         if (typeof parsed.requestTimeout === "number") {
            return parsed.requestTimeout;
         }
      } catch {
         // The connector refuses it at the first statement and says why.
      }
   }
   return config.requestTimeoutMs ?? 0;
}

/** The members of mssql's pool this one uses or replaces. */
interface MssqlPoolInternals {
   config: MssqlConfig;
   _connected: boolean;
   _poolCreate(): Promise<TdsConnection>;
   on(event: string, listener: (...args: unknown[]) => void): unknown;
}

const MssqlPool = mssql.ConnectionPool as unknown as new (
   config: MssqlConfig,
) => MssqlPoolInternals;

export interface BrokeredSqlServerPoolArgs {
   connectionName: string;
   /** The environment that names the connection, for /status and its warnings. */
   environment?: string;
   /** The connector's configuration (Malloy's `SQLServerConfiguration`). */
   config: SQLServerConfiguration;
   /** The connection's own pool sizes, over the settings'. */
   poolSizes?: { query?: number; build?: number };
   /** Ignored, with a warning: there is no transaction-mode pooler for SQL Server. */
   pooler?: "none" | "transaction";
   /**
    * A connection test's: a session group of its own, never reused, so every
    * session is a fresh login (under the database's cap) and the test proves
    * the credentials it was given, never lent a live connection's session.
    */
   probe?: boolean;
   /** Replaces the login (a spec's fake driver). */
   connect?: SqlServerSessionSpec["connect"];
   /** Replaces {@link PROBE_SETTINGS_MS} (a spec's). */
   probeSettingsMs?: number;
}

/** How long a connection test's session may take to answer its lane settings: the broker's own bound on a lend. */
const PROBE_SETTINGS_MS = 10_000;

/** Numbers each connection test's own session group. */
let probeGroups = 0;

/** Connections already warned that `pooler` means nothing for SQL Server. */
const warnedPooler = new Set<string>();

/**
 * An mssql `ConnectionPool` whose connections are the broker's sessions.
 * Requests made on it (`pool.request()`) acquire a session in their scope's
 * lane when they run and give it back when they end: a query or a build
 * from the connection's own pools, a catalog read (the `metadata` lane)
 * from its catalog connection, a second member on the same login. Its tarn
 * pool is never built; `close()` leaves the broker, and a later request
 * joins it again.
 */
export class BrokeredSqlServerPool extends MssqlPool {
   private member?: BrokerMember<SqlServerSession>;
   private catalog?: BrokerMember<SqlServerSession>;
   /** Closed for good: a request now is refused rather than joining again. */
   private retired = false;
   private readonly leases = new Map<TdsConnection, Lease<SqlServerSession>>();
   /** Members left and still closing (their leases not all back). */
   private readonly closing = new Set<Promise<void>>();

   constructor(private readonly args: BrokeredSqlServerPoolArgs) {
      const config = driverConfig(args.config) as MssqlConfig;
      config.connectionTimeout ??= SQLSERVER_CONNECT_TIMEOUT_MS;
      config.options = {
         ...config.options,
         // What sys.dm_exec_sessions shows as program_name; the connection's
         // own applicationName, when it sets one, is kept.
         appName: config.options?.appName ?? SQLSERVER_APPLICATION_NAME,
      };
      super(config);
      // Requests check that their pool is connected; it always is.
      this._connected = true;
      // A session's connection erroring after login emits here too; the
      // session already marks itself broken.
      this.on("error", () => undefined);
      if (
         args.pooler === "transaction" &&
         !warnedPooler.has(args.connectionName)
      ) {
         warnedPooler.add(args.connectionName);
         logger.warn(
            'pooler: "transaction" has no meaning for a SQL Server connection and is ignored; its sessions are reused and reset',
            { connection: args.connectionName },
         );
      }
   }

   /** The connection's name, for messages. */
   get connectionName(): string {
      return this.args.connectionName;
   }

   /**
    * Join the broker now, before the first statement, so /status lists the
    * connection from load. Opens no session.
    */
   declare(): void {
      this.joined();
   }

   /** Statements of this connection waiting for a session now, its catalog connection's included. */
   get waitingCount(): number {
      return (this.member?.waiting() ?? 0) + (this.catalog?.waiting() ?? 0);
   }

   /** The member a statement in `lane` is lent from: a catalog read goes to the catalog connection. */
   private memberFor(lane: Lane): BrokerMember<SqlServerSession> {
      const member = this.joined();
      return lane === "metadata" && this.catalog ? this.catalog : member;
   }

   /** This connection's members, joined on first use. */
   private joined(): BrokerMember<SqlServerSession> {
      if (this.member) return this.member;
      if (this.retired) {
         throw new Error(`Connection '${this.args.connectionName}' is closed`);
      }
      // Numbered again at each join: a drain retires the old number with its
      // group, and an identical pool joining later must find this one's.
      const probe = this.args.probe === true;
      const requestTimeout = ownRequestTimeoutMs(this.args.config);
      // Keyed by the request timeout the connection sets, not the driver's
      // (which reads unset as 10 min): a session carries its opener's.
      const groupKey = probe
         ? `sqlserver-probe-${++probeGroups}`
         : sqlserverGroupKey({ ...this.config, requestTimeout });
      const driver = sqlserverSessionDriver({
         requestTimeoutMs: requestTimeout,
         connect: this.args.connect ?? ((observe) => this.login(observe)),
      });
      const common = {
         groupKey,
         connectionName: this.args.connectionName,
         ...(this.args.environment !== undefined
            ? { environment: this.args.environment }
            : {}),
         ...(this.args.poolSizes ? { poolSizes: this.args.poolSizes } : {}),
         driver,
      };
      // Each member retires the key only once neither still uses the group,
      // nor another connection with the same login.
      let groupsLive = probe ? 0 : 2;
      const onGroupRetired = () => {
         if (--groupsLive === 0 && !sessionBroker().groupInUse(groupKey)) {
            retireSqlServerGroupKey(groupKey);
         }
      };
      this.member = sessionBroker().register<SqlServerSession>({
         ...common,
         ...(probe ? {} : { onGroupRetired }),
         // A probe's session is closed after its statement, never kept, and
         // it logs in on its catalog connection's token, outside every pool.
         reuse: !probe,
         ...(probe ? { probe: true as const } : {}),
      });
      if (!probe) {
         this.catalog = sessionBroker().register<SqlServerSession>({
            ...common,
            role: "catalog",
            onGroupRetired,
            reuse: true,
         });
      }
      return this.member;
   }

   /** One login through mssql's own connection factory, with its error wrapping. */
   private login(
      observe: (connection: TdsConnection) => void,
   ): Promise<TdsConnection> {
      // mssql calls beforeConnect synchronously as it makes the connection,
      // before the server can answer, so the hook set here is this login's.
      this.config.beforeConnect = (connection: unknown) =>
         observe(connection as TdsConnection);
      try {
         return this._poolCreate();
      } finally {
         this.config.beforeConnect = undefined;
      }
   }

   /** mssql's `acquire`: a session from the broker, in the caller's lane. */
   acquire(
      _requester: unknown,
      callback?: (
         err: unknown,
         connection?: TdsConnection,
         config?: MssqlConfig,
      ) => void,
   ): Promise<TdsConnection> | this {
      let leased: Promise<TdsConnection>;
      try {
         const probe = this.args.probe === true;
         const lane = currentSessionScope()?.lane ?? "query";
         leased = this.memberFor(lane)
            .acquire("query", "query")
            .then(async (lease) => {
               // A connection test's session is lent without settings (it is
               // never reused): it gets its lane's here, its deadline with
               // them, as every other catalog read does.
               if (probe) {
                  const scope = currentSessionScope();
                  // Bounded as the broker bounds a lend, whatever the lane's
                  // timeout (0 sets none): a server that stops answering
                  // the settings closes the session, not holds its slot.
                  const boundMs =
                     this.args.probeSettingsMs ?? PROBE_SETTINGS_MS;
                  let timer: ReturnType<typeof setTimeout> | undefined;
                  try {
                     await Promise.race([
                        lendToLane(
                           lease.session,
                           scope?.lane ?? "query",
                           scope?.path ?? "query",
                           scope?.statementTimeoutMs,
                        ),
                        new Promise<never>((_, reject) => {
                           timer = setTimeout(
                              () =>
                                 reject(
                                    new Error(
                                       `The SQL Server session's lane settings did not answer within ${boundMs} ms`,
                                    ),
                                 ),
                              boundMs,
                           );
                           (timer as { unref?: () => void }).unref?.();
                        }),
                     ]);
                  } catch (err) {
                     lease.release(true);
                     throw err;
                  } finally {
                     clearTimeout(timer);
                  }
               }
               const connection = lease.session.connection;
               this.leases.set(connection, lease);
               return connection;
            });
      } catch (err) {
         leased = Promise.reject(err);
      }
      if (typeof callback === "function") {
         leased.then(
            (connection) =>
               process.nextTick(callback, null, connection, this.config),
            (err: unknown) => process.nextTick(callback, err),
         );
         return this;
      }
      return leased;
   }

   /** mssql's `release`: the session back to the broker, destroyed after a cancel. */
   release(connection?: TdsConnection): this {
      if (!connection) return this;
      const lease = this.leases.get(connection);
      if (!lease) return this;
      this.leases.delete(connection);
      const session = lease.session;
      lease.release(session.cancelled || session.broken);
      return this;
   }

   /** Leave the broker; resolves once every session it lent is back. */
   async end(): Promise<void> {
      const members = [this.member, this.catalog];
      this.member = undefined;
      this.catalog = undefined;
      for (const member of members) {
         if (!member) continue;
         const closing = member.close();
         this.closing.add(closing);
         void closing
            .catch(() => undefined)
            .finally(() => this.closing.delete(closing));
      }
      // Every close begun, a drain's already under way included, so a
      // terminal close confirms that every lease it lent is back.
      await Promise.all([...this.closing]);
   }

   /**
    * Leave the broker for good, as the environment that made this pool is
    * released: a request that arrives after is refused, so no member of the
    * connection's pools outlives the environment.
    */
   async retire(): Promise<void> {
      this.retired = true;
      await this.end();
   }

   /** mssql's `close`, as Malloy's connector drains its pool. */
   close(callback?: (err?: unknown) => void): Promise<void> | this {
      const ended = this.end();
      if (typeof callback === "function") {
         ended.then(
            () => callback(),
            (err: unknown) => callback(err),
         );
         return this;
      }
      return ended;
   }

   /** Already connected: requests join the broker as they run. */
   connect(callback?: (err?: unknown) => void): Promise<this> | this {
      if (typeof callback === "function") {
         process.nextTick(callback, null, this);
         return this;
      }
      return Promise.resolve(this);
   }
}
