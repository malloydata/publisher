// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Postgres under the session broker: how a session logs in, is reset, takes
 * a lane's settings and is cancelled ({@link postgresSessionDriver}), and the
 * `pg.Pool`-shaped facade Malloy's `PooledPostgresConnection` reads and
 * streams through ({@link BrokeredPgPool}), so every statement it sends goes
 * through the broker.
 */

import net from "node:net";
import tls from "node:tls";
import { pgConninfoParams } from "../connections/postgres_conninfo";
import { Client, type ClientConfig, type QueryResult } from "pg";
import { markSessionSetupFailure } from "../../errors";
import { settings } from "../../settings";
import type { BrokerMember, Lease, SessionDriver } from "./broker";
import { sessionBroker } from "./instance";
import {
   type BuildBackend,
   currentSessionScope,
   enterSessionScope,
   type Lane,
} from "./scope";

/** One Postgres session: its client, and whether it broke or was closed. */
export interface PgSession {
   client: Client;
   broken: boolean;
   closed: boolean;
   /** The lane settings it was last lent with, to apply again after a setup that resets them. */
   laneSettings?: string;
   /** A statement on it set a custom (dotted) setting, which its reset cannot remove. */
   customSet?: boolean;
}

/**
 * Whether `sql` may set a custom (dotted) setting: `set_config(...)`, or
 * `SET [SESSION|LOCAL] a.b`. Postgres lists no such placeholder anywhere a
 * reset could find it (not in pg_settings, not in SHOW ALL), and DISCARD
 * ALL leaves it reading '' where a fresh session reads null, so the
 * statement text is what tells.
 */
export function setsCustomSetting(sql: string): boolean {
   // Comments are whitespace to Postgres; quotes around an identifier are
   // not part of its name. A broader match only costs a fresh login.
   const text = sql.replace(/\/\*[\s\S]*?\*\//g, " ").replace(/--[^\n]*/g, " ");
   return (
      /set_config/i.test(text) ||
      /\bSET\s+(?:SESSION\s+|LOCAL\s+)?"?[A-Za-z_][\w$]*"?\s*\.\s*"?[A-Za-z_]/i.test(
         text,
      )
   );
}

/** A session that set a custom setting a fresh login would not have. */
export class CustomSettingLeftError extends Error {
   constructor() {
      super(
         "the session set a custom setting that its reset cannot remove; closed rather than lent again",
      );
      this.name = "CustomSettingLeftError";
   }
}

/**
 * How long a catalog read waits for a lock before it fails, so it never
 * queues behind a long DDL lock (docs/database-sessions.md §4, §7). Fixed.
 */
export const METADATA_LOCK_TIMEOUT_MS = 5_000;

/**
 * How long a session may sit inside a transaction with no statement before
 * the database ends it, so one a client abandoned mid-transaction does not
 * hold its locks. Fixed.
 */
export const IDLE_IN_TRANSACTION_TIMEOUT_MS = 60_000;

/** How long a cancel request may take to send before the session is destroyed anyway. */
const CANCEL_SEND_TIMEOUT_MS = 2_000;

/** Postgres's message for a login refused for lack of connections (`53300`), and a pooler's. */
const REFUSED_LOGIN = [
   /^sorry, too many clients already/,
   /^remaining connection slots are reserved/,
   /^too many connections for (role|database) /,
   /^no more connections allowed/,
   /\(EMAXCONNSESSION\)/,
];

export interface PostgresSessionSpec {
   /** What `pg.Client` connects with. */
   clientConfig: ClientConfig;
   /** The connection's session setup (Malloy's `connectionSetup`). */
   setup: (client: Client) => Promise<void>;
   /** The connection's own `statementTimeoutMilliseconds`, which wins when lower. */
   statementTimeoutMs?: number;
   /** Overrides {@link CONNECT_TIMEOUT_MS} (a spec's). */
   connectTimeoutMs?: number;
   /** The connection's `buildStatementTimeoutMs`, replacing the setting's. */
   buildStatementTimeoutMs?: number;
}

/**
 * How long a login may take, from the socket's connect to the server's ready
 * (the pool's 30 s before the broker), so an address that never answers
 * gives its slot back. Fixed, not a setting.
 */
export const CONNECT_TIMEOUT_MS = 30_000;

/** The `statement_timeout` a lane gets from settings; 0 sets none. */
export function laneStatementTimeoutMs(lane: Lane): number {
   switch (lane) {
      case "query":
         return settings.get("sessions.queryStatementTimeoutMs");
      case "metadata":
         return settings.get("sessions.metadataStatementTimeoutMs");
      case "build":
         return settings.get("sessions.buildStatementTimeoutMs");
   }
}

/** The lower of two timeouts where 0 or undefined is none. */
export function lowerTimeout(a: number, b: number | undefined): number {
   if (!b || b <= 0) return a;
   if (a <= 0) return b;
   return Math.min(a, b);
}

/**
 * `malloy-publisher/<lane>/<path>`, as `application_name` takes it: 63
 * bytes, no quotes. A catalog read (the `metadata` lane) runs on the
 * connection's catalog connection and is named `catalog`.
 */
export function applicationName(lane: Lane, path: string): string {
   const clean = path.replace(/[^A-Za-z0-9_.:/-]/g, "_");
   const name = lane === "metadata" ? "catalog" : lane;
   return `malloy-publisher/${name}/${clean}`.slice(0, 63);
}

/** The settings a session takes as it is lent to `lane`, as one round trip of SQL. */
export function laneSettingsSQL(
   lane: Lane,
   path: string,
   connectionStatementTimeoutMs: number | undefined,
   /** The query lane's timeout for this statement, from its request. */
   requestStatementTimeoutMs?: number,
   /** The build lane's timeout for this connection, replacing the setting's. */
   connectionBuildStatementTimeoutMs?: number,
): string {
   const parts: string[] = [];
   const laneTimeout =
      lane === "query" && requestStatementTimeoutMs !== undefined
         ? requestStatementTimeoutMs
         : lane === "build" && connectionBuildStatementTimeoutMs !== undefined
           ? connectionBuildStatementTimeoutMs
           : laneStatementTimeoutMs(lane);
   const timeout = lowerTimeout(laneTimeout, connectionStatementTimeoutMs);
   if (timeout > 0) parts.push(`SET statement_timeout = ${timeout}`);
   if (lane === "metadata") {
      parts.push(`SET lock_timeout = ${METADATA_LOCK_TIMEOUT_MS}`);
      parts.push("SET default_transaction_read_only = on");
   }
   parts.push(
      `SET idle_in_transaction_session_timeout = ${IDLE_IN_TRANSACTION_TIMEOUT_MS}`,
   );
   parts.push(`SET application_name = '${applicationName(lane, path)}'`);
   return parts.join("; ");
}

/**
 * How often a build session's backend checks, while a statement runs, that
 * Publisher is still connected (`client_connection_check_interval`,
 * Postgres 14 and later). A process that dies mid-build leaves its
 * statement running until it next writes to the socket, which a long CTAS
 * may never do; with the check, the backend cancels it within this long.
 */
export const BUILD_CLIENT_CHECK_INTERVAL_MS = 10_000;

/**
 * The statement that sets {@link BUILD_CLIENT_CHECK_INTERVAL_MS} on a
 * session lent to the `build` lane. Its own round trip, after the lane's
 * settings: an older Postgres refuses the parameter, and a platform that
 * cannot detect a closed socket refuses a value other than 0, either of
 * which would fail every setting sent with it.
 */
export const BUILD_CLIENT_CHECK_SQL = `SET client_connection_check_interval = ${BUILD_CLIENT_CHECK_INTERVAL_MS}`;

/**
 * Whether `error`, from {@link BUILD_CLIENT_CHECK_SQL}, says the database
 * will never take it: an unknown parameter (before Postgres 14, or a
 * Postgres-compatible database without it) or a value its platform refuses.
 */
function refusesClientCheck(error: unknown): boolean {
   const code = (error as { code?: unknown } | undefined)?.code;
   return code === "42704" || code === "22023";
}

/**
 * The backend a build's session runs on, read from `pg_stat_activity`, told
 * to the build's scope (`onBuildSession`) before its statement is sent. A
 * read that fails reports nothing: the run's `application_name` still finds
 * the statement. A scope that does not take it fails the statement unsent.
 */
async function reportBuildBackend(client: Client): Promise<void> {
   const onBuildSession = currentSessionScope()?.onBuildSession;
   if (!onBuildSession) return;
   let backend: BuildBackend | undefined;
   try {
      const result = await client.query(BUILD_BACKEND_SQL);
      const row = result.rows[0] as
         | {
              pid?: unknown;
              backend_start?: unknown;
              application_name?: unknown;
           }
         | undefined;
      if (row && typeof row.pid === "number") {
         backend = {
            pid: row.pid,
            backendStart: String(row.backend_start ?? ""),
            applicationName: String(row.application_name ?? ""),
         };
      }
   } catch {
      return;
   }
   if (backend) await onBuildSession(backend);
}

/** The session's own backend: its pid, when it started, and its `application_name`. */
export const BUILD_BACKEND_SQL =
   "SELECT pid, backend_start::text AS backend_start, application_name FROM pg_stat_activity WHERE pid = pg_backend_pid()";

/** Whether `error`, from a login, is the database or a pooler refusing for lack of connections. */
export function isRefusedLogin(error: unknown): boolean {
   const e = error as { code?: unknown; message?: unknown } | undefined;
   if (e?.code === "53300") return true;
   const message = typeof e?.message === "string" ? e.message : "";
   return REFUSED_LOGIN.some((pattern) => pattern.test(message));
}

/**
 * Send Postgres's cancel request for what `client` runs now. Never throws.
 * Over TLS when the session's own connection uses TLS, with its options, so
 * the request's key is never sent in the clear to a server reached over
 * TLS; a server that will not take TLS for it is sent nothing.
 */
export function sendCancel(client: Client): Promise<void> {
   const c = client as unknown as {
      processID?: number | null;
      secretKey?: number | null;
      host?: string;
      port?: number;
      ssl?: unknown;
   };
   if (typeof c.processID !== "number" || typeof c.secretKey !== "number") {
      return Promise.resolve();
   }
   const packet = Buffer.allocUnsafe(16);
   packet.writeInt32BE(16, 0);
   packet.writeInt16BE(1234, 4);
   packet.writeInt16BE(5678, 6);
   packet.writeInt32BE(c.processID, 8);
   packet.writeInt32BE(c.secretKey, 12);
   const ssl = c.ssl;
   return new Promise((resolve) => {
      const host = c.host ?? "localhost";
      const socket = host.startsWith("/")
         ? net.connect(`${host}/.s.PGSQL.${c.port ?? 5432}`)
         : net.connect(c.port ?? 5432, host);
      let secure: tls.TLSSocket | undefined;
      const done = () => {
         clearTimeout(timer);
         secure?.destroy();
         socket.destroy();
         resolve();
      };
      const timer = setTimeout(done, CANCEL_SEND_TIMEOUT_MS);
      socket.once("error", done);
      socket.once("close", done);
      socket.once("connect", () => {
         if (!ssl) {
            socket.end(packet);
            return;
         }
         // SSLRequest, then the cancel over the TLS it agrees to.
         const request = Buffer.allocUnsafe(8);
         request.writeInt32BE(8, 0);
         request.writeInt16BE(1234, 4);
         request.writeInt16BE(5679, 6);
         socket.write(request);
         socket.once("data", (answer: Buffer) => {
            if (answer[0] !== 0x53) return done();
            const options =
               typeof ssl === "object" && ssl !== null
                  ? (ssl as tls.ConnectionOptions)
                  : {};
            // As pg's own upgrade: the host to verify the certificate
            // against, an IP literal included (a socket to an IP names no
            // host, so Node would check `localhost`), SNI only for a name,
            // and the client key, which pg keeps non-enumerable.
            const key = (options as { key?: tls.ConnectionOptions["key"] }).key;
            const upgraded = tls.connect({
               ...(host.startsWith("/") ? {} : { host }),
               ...(net.isIP(host) || host.startsWith("/")
                  ? {}
                  : { servername: host }),
               ...options,
               ...(key !== undefined ? { key } : {}),
               socket,
            });
            secure = upgraded;
            upgraded.once("secureConnect", () => upgraded.end(packet));
            upgraded.once("error", done);
            upgraded.once("close", done);
         });
      });
   });
}

/** The broker's driver for one Postgres connection's sessions. */
export function postgresSessionDriver(
   spec: PostgresSessionSpec,
): SessionDriver<PgSession> {
   // Once the database has refused the build lane's client check, it is not
   // asked again: the answer is the server's, not the session's.
   let clientCheckRefused = false;
   return {
      async open() {
         const client = new Client({
            connectionTimeoutMillis:
               spec.connectTimeoutMs ?? CONNECT_TIMEOUT_MS,
            // A session the network drops while it sits idle is noticed.
            keepAlive: true,
            ...spec.clientConfig,
         });
         const session: PgSession = { client, broken: false, closed: false };
         // The database ending the session between statements emits `error`
         // with no statement to fail: unheard, it would end the process.
         client.on("error", () => {
            session.broken = true;
         });
         client.on("end", () => {
            session.broken = true;
         });
         try {
            await client.connect();
            await spec.setup(client).catch((err: unknown) => {
               throw markSessionSetupFailure(err);
            });
         } catch (err) {
            session.closed = true;
            client.end().catch(() => undefined);
            throw err;
         }
         return session;
      },
      async reset(session) {
         // Each its own round trip: DISCARD ALL cannot run in a transaction.
         await session.client.query("ROLLBACK");
         await session.client.query("DISCARD ALL");
         // DISCARD ALL resets a custom (dotted) setting's value but not the
         // setting itself: the next borrower would read '' where a fresh
         // session reads null. A session that set one is closed instead.
         if (session.customSet) throw new CustomSettingLeftError();
         await spec.setup(session.client).catch((err: unknown) => {
            throw markSessionSetupFailure(err);
         });
         session.laneSettings = undefined;
      },
      async lend(session, lane, path, options) {
         const sql = laneSettingsSQL(
            lane,
            path,
            spec.statementTimeoutMs,
            options?.statementTimeoutMs,
            spec.buildStatementTimeoutMs,
         );
         // The caller's statement has not run: a failure here is the
         // session's, whatever its SQLSTATE (#2664).
         await session.client.query(sql).catch((err: unknown) => {
            throw markSessionSetupFailure(err);
         });
         session.laneSettings = sql;
         // A build session only: its statement ends when Publisher's process
         // does, rather than running on as an orphan. Best-effort: a
         // database that refuses it builds without it.
         if (lane === "build" && !clientCheckRefused) {
            await session.client
               .query(BUILD_CLIENT_CHECK_SQL)
               .catch((err: unknown) => {
                  if (refusesClientCheck(err)) {
                     clientCheckRefused = true;
                     return;
                  }
                  // The session itself failed (the connection's own error, a
                  // terminated backend, class 08 or 57P, which arrives
                  // before the client's own `error` and `end`): the lend
                  // fails as the lane settings' would, so the broker
                  // replaces the session rather than lend a dead one. Any
                  // other database answer leaves the session usable.
                  if (session.closed || brokeSession(session, err)) {
                     throw markSessionSetupFailure(err);
                  }
               });
         }
         if (lane === "build") await reportBuildBackend(session.client);
      },
      cancel: (session) => sendCancel(session.client),
      close(session) {
         if (session.closed) return;
         session.closed = true;
         // A row stream on the session (Malloy's runSQLStream) fails on the
         // client's `error`, never on its end: pg-cursor's close waits for a
         // reply the closed socket never sends, so a statement that ignored
         // its cancel would hang its stream, and the lease under it, for
         // good. The session's own listener (open) always hears it too.
         session.client.emit("error", new Error("the session was closed"));
         // pg's end() can wait on a socket that already closed: never awaited.
         session.client.end().catch(() => undefined);
      },
      broken: (session) => session.broken || session.closed,
      isRefusal: isRefusedLogin,
   };
}

/**
 * What tells one Postgres database from another: host, port and name. For an
 * SSH-tunnelled connection, the caller passes the far end's.
 */
export function postgresDatabaseKey(target: {
   host?: string;
   port?: number | string;
   database?: string;
}): string {
   // A host name is case-insensitive (a Unix socket's path is not), so
   // `DB.example` and `db.example` share one cap.
   const host = target.host ?? "";
   const folded = host.startsWith("/") ? host : host.toLowerCase();
   return `postgres:${folded}:${target.port ?? 5432}/${target.database ?? ""}`;
}

/**
 * The fields a libpq keyword/value connection string (`host=h port=5432
 * dbname=d`) names, which `pg` does not parse: it reads only a URI.
 */
function keywordConnectionString(text: string): ClientConfig | undefined {
   if (/^[a-z][a-z0-9+.-]*:\/\//i.test(text.trim())) return undefined;
   // Read as libpq reads it (postgres_conninfo.ts): escapes decoded in
   // quoted and bare values alike, a nested dbname expanded in place, a
   // later keyword winning, so the key is the database the attach opens.
   const fields = pgConninfoParams(text);
   if (!fields || fields.size === 0) return undefined;
   const port = fields.get("port");
   return {
      // libpq dials hostaddr when both are set: the database is there.
      host: fields.get("hostaddr") ?? fields.get("host"),
      port: port === undefined ? undefined : Number(port),
      database: fields.get("dbname"),
      user: fields.get("user"),
   };
}

/** Where a client config connects: what `pg` resolves, defaults and environment included. */
export function postgresTarget(config: ClientConfig): {
   host: string;
   port: number;
   database: string;
} {
   const keyword =
      typeof config.connectionString === "string"
         ? keywordConnectionString(config.connectionString)
         : undefined;
   const resolved: ClientConfig = keyword
      ? {
           ...config,
           connectionString: undefined,
           ...Object.fromEntries(
              Object.entries(keyword).filter(([, v]) => v !== undefined),
           ),
        }
      : config;
   const probe = new Client(resolved) as unknown as {
      host: string;
      port: number;
      database?: string;
      user?: string;
   };
   return {
      host: probe.host,
      port: probe.port,
      database: probe.database ?? probe.user ?? "",
   };
}

/** What makes two connections' sessions interchangeable: an opaque key, never logged. */
export function postgresGroupKey(
   config: ClientConfig,
   setupSQL: string | undefined,
   pooler: string,
): string {
   const parts = JSON.stringify([
      config.user,
      config.password,
      config.host,
      config.port,
      config.database,
      config.connectionString,
      config.ssl ?? null,
      setupSQL ?? "",
      pooler,
   ]);
   // Numbered, never hashed: the credentials stay in this process's memory,
   // where the connection already holds them, and no digest of a password
   // is made that could be read or logged.
   let key = groupKeys.get(parts);
   if (key === undefined) {
      key = `pg-group-${++groupKeyCount}`;
      groupKeys.set(parts, key);
      groupParts.set(key, parts);
   }
   return key;
}

/** Each distinct session identity seen, by its parts, to its group key, while its group lives. */
const groupKeys = new Map<string, string>();
const groupParts = new Map<string, string>();
let groupKeyCount = 0;

/** Forget a group's key once the broker retired it, a rotated password with it. */
export function retirePostgresGroupKey(key: string): void {
   const parts = groupParts.get(key);
   if (parts === undefined) return;
   groupParts.delete(key);
   groupKeys.delete(parts);
}

/** How many group keys are held now (a spec's). */
export function postgresGroupKeyCount(): number {
   return groupKeys.size;
}

/**
 * On a client {@link BrokeredPgPool.connect} lends: the lane settings it was
 * lent with, which a caller that runs the connection's setup again on it
 * (Malloy's `.sql()` schema read) applies again after, so the setup's own
 * `statement_timeout` does not replace the lane's.
 */
export const LANE_SETTINGS = Symbol("publisher.laneSettings");

/** Apply a lent client's lane settings again, after a setup that reset them. */
export async function reapplyLaneSettings(client: unknown): Promise<void> {
   const sql = (client as { [LANE_SETTINGS]?: unknown })[LANE_SETTINGS];
   if (typeof sql === "string") {
      await (client as Client).query(sql);
   }
}

/** The lane and path a statement goes in: its scope's, else the given ones. */
function laneOf(defaultLane: Lane, defaultPath: string): [Lane, string] {
   const scope = currentSessionScope();
   return [scope?.lane ?? defaultLane, scope?.path ?? defaultPath];
}

/** Whether an error a statement failed with left the session unusable. */
function brokeSession(session: PgSession, error: unknown): boolean {
   return session.broken || errorBreaksSession(error);
}

/**
 * Whether a statement that failed with `error` leaves its session unfit to
 * lend again: a connection-level failure, or a cancel.
 */
export function errorBreaksSession(error: unknown): boolean {
   const code = (error as { code?: unknown } | undefined)?.code;
   // A database error carries a SQLSTATE; a connection-level one does not,
   // or is in class 08 (connection exception) or 57P (operator intervention).
   if (typeof code !== "string") return true;
   // 57014: cancelled (a statement timeout, a cancel request): a cancelled
   // session is destroyed rather than reused.
   return code.startsWith("08") || code.startsWith("57P") || code === "57014";
}

/**
 * The SQL a `client.query` argument carries, in each shape pg accepts: a
 * string, a config or `Query` (`text`), a `pg-cursor` (`text`), or a
 * `pg-query-stream` row stream, which keeps its text on its cursor.
 */
export function statementTextOf(first: unknown): string | undefined {
   if (typeof first === "string") return first;
   if (typeof first !== "object" || first === null) return undefined;
   const { text, cursor } = first as { text?: unknown; cursor?: unknown };
   if (typeof text === "string") return text;
   if (typeof cursor === "object" && cursor !== null) {
      const inner = (cursor as { text?: unknown }).text;
      if (typeof inner === "string") return inner;
   }
   return undefined;
}

/**
 * Whether a `client.query` argument may leave a custom setting behind. An
 * object whose SQL cannot be read counts as one, so its session is closed
 * rather than lent again with a setting nobody saw.
 */
export function mayLeaveCustomSetting(first: unknown): boolean {
   const sql = statementTextOf(first);
   if (sql !== undefined) return setsCustomSetting(sql);
   return typeof first === "object" && first !== null;
}
/**
 * A `pg.Pool` as Malloy's `PooledPostgresConnection` uses one (`query`,
 * `connect` and a client's `release`, `end`), over two broker members of
 * one connection: its own, whose `query` and `build` pools take its
 * queries and builds, and its catalog connection, which takes every catalog
 * read (the `metadata` lane). This is the router: whichever lane a
 * statement's scope or its caller names, a catalog read never enters the
 * user connection's pools.
 */
export class BrokeredPgPool {
   constructor(
      private readonly member: BrokerMember<PgSession>,
      /** The connection's own `statementTimeoutMilliseconds`, which wins when lower. */
      private readonly connectionStatementTimeoutMs?: number,
      /** Its catalog connection; absent for a connection test's pool, which logs in on its catalog connection's token. */
      private readonly catalog?: BrokerMember<PgSession>,
   ) {}

   get connectionName(): string {
      return this.member.connectionName;
   }

   /** Statements of this connection waiting for a session now, its catalog connection's included. */
   get waitingCount(): number {
      return this.member.waiting() + (this.catalog?.waiting() ?? 0);
   }

   /** The member a statement in `lane` is lent from. */
   private memberFor(lane: Lane): BrokerMember<PgSession> {
      return lane === "metadata" && this.catalog ? this.catalog : this.member;
   }

   async query(
      text: unknown,
      values?: unknown[],
   ): Promise<QueryResult | QueryResult[]> {
      const [lane, path] = laneOf("query", "query");
      const lease = await this.memberFor(lane).acquire(lane, path);
      let destroy = false;
      const client = lease.session.client;
      if (mayLeaveCustomSetting(text)) {
         lease.session.customSet = true;
      }
      try {
         // A catalog read is read-only. A session that was lent its lane's
         // settings is so already; one that was not (behind a
         // transaction-mode pooler, or a connection test's) runs it in a
         // read-only transaction of its own, which a pooler keeps on one
         // backend, and rolls it back.
         if (lane === "metadata" && lease.session.laneSettings === undefined) {
            await beginReadOnlyCatalogRead(
               client,
               this.connectionStatementTimeoutMs,
            );
            try {
               return (await client.query(
                  text as string,
                  values,
               )) as unknown as QueryResult | QueryResult[];
            } finally {
               await client.query("ROLLBACK").catch(() => {
                  destroy = true;
               });
            }
         }
         return (await client.query(text as string, values)) as unknown as
            | QueryResult
            | QueryResult[];
      } catch (err) {
         destroy = destroy || brokeSession(lease.session, err);
         throw err;
      } finally {
         lease.release(destroy);
      }
   }

   /**
    * A session held until its `release(err?)`: Malloy's row stream, and a
    * `.sql()` schema read. `release` with an error destroys it (a stream
    * stopped mid-fetch), else it goes back reset.
    */
   connect(
      defaultLane: Lane = "query",
      defaultPath = "query",
   ): Promise<Client & { release(err?: unknown): void }> {
      const [scopeLane, scopePath] = laneOf(defaultLane, defaultPath);
      // An explicit catalog read (getClient()'s `.sql()` schema read) is a
      // catalog read whatever lane its caller's scope names: a build's or
      // an extract's scope must not send it to the build pool.
      const explicitCatalog = defaultLane === "metadata";
      const lane: Lane = explicitCatalog ? "metadata" : scopeLane;
      const path =
         explicitCatalog && currentSessionScope()?.lane !== "metadata"
            ? defaultPath
            : scopePath;
      // Asked for before the caller is marked as holding it.
      const leased = this.memberFor(lane).acquire(lane, path);
      // The caller holds this lease past this call (a row stream it reads):
      // until it comes back, the caller must not wait for a second one.
      const hold = { active: true };
      enterSessionScope({ holding: hold });
      return leased.then(
         (lease: Lease<PgSession>) => {
            const client = lease.session.client;
            const release = (err?: unknown) => {
               hold.active = false;
               lease.release(
                  (err !== undefined && err !== false) || lease.session.broken,
               );
            };
            const query = (...args: unknown[]) => {
               if (mayLeaveCustomSetting(args[0])) {
                  lease.session.customSet = true;
               }
               return (client.query as (...a: unknown[]) => unknown).apply(
                  client,
                  args,
               );
            };
            return new Proxy(client, {
               get(target, prop) {
                  if (prop === "release") return release;
                  if (prop === "query") return query;
                  if (prop === LANE_SETTINGS) return lease.session.laneSettings;
                  const value = Reflect.get(target, prop) as unknown;
                  return typeof value === "function"
                     ? value.bind(target)
                     : value;
               },
            }) as Client & { release(err?: unknown): void };
         },
         (err: unknown) => {
            hold.active = false;
            throw err;
         },
      );
   }

   /**
    * Leave the broker, the catalog connection with the connection, so an SSH
    * tunnel never closes behind a live catalog session: idle sessions close;
    * resolves once every session either lent is back.
    */
   async end(): Promise<void> {
      await Promise.all([this.member.close(), this.catalog?.close()]);
   }

   on(): this {
      return this;
   }
}

/** Numbers each connection test's own session group. */
let probeGroups = 0;

/**
 * Register one Postgres connection with the process's broker: its own
 * member and its catalog connection, a second member on the same login
 * (the same client config, setup and pooler, so through the same tunnel)
 * with its own pools, token bucket and breaker.
 */
export function brokeredPgPool(args: {
   connectionName: string;
   clientConfig: ClientConfig;
   setup: (client: Client) => Promise<void>;
   setupSQL?: string;
   statementTimeoutMs?: number;
   pooler?: "none" | "transaction";
   buildStatementTimeoutMs?: number;
   /** A connection test's: a group of its own, never reused, so every session is a fresh login. */
   probe?: boolean;
   /** The environment that names the connection: half its identity. */
   environment?: string;
   /** The connection's own pool sizes, over the settings'. */
   poolSizes?: { query?: number; build?: number };
}): BrokeredPgPool {
   const pooler = args.pooler ?? "none";
   // Sessions differ by their build timeout too: their lane settings say so.
   // A probe's group is its own: it shares no idle session with the live
   // connection whose login it would otherwise match.
   const groupKey = args.probe
      ? `probe:${++probeGroups}`
      : postgresGroupKey(
           args.clientConfig,
           args.setupSQL,
           `${pooler}|build:${args.buildStatementTimeoutMs ?? ""}`,
        );
   const driver = postgresSessionDriver({
      clientConfig: args.clientConfig,
      setup: args.setup,
      ...(args.statementTimeoutMs !== undefined
         ? { statementTimeoutMs: args.statementTimeoutMs }
         : {}),
      ...(args.buildStatementTimeoutMs !== undefined
         ? { buildStatementTimeoutMs: args.buildStatementTimeoutMs }
         : {}),
   });
   const common = {
      groupKey,
      connectionName: args.connectionName,
      ...(args.environment !== undefined
         ? { environment: args.environment }
         : {}),
      ...(args.poolSizes ? { poolSizes: args.poolSizes } : {}),
      // A pooler's logins are per statement and skip the bucket; a
      // connection test's still take a token, so tests stay bounded by the
      // catalog connection's burst behind a pooler too.
      ...(pooler === "transaction" && !args.probe
         ? { loginRateExempt: true }
         : {}),
      driver,
   };
   // Each member retires the key only once neither still uses the group,
   // nor another connection with the same login.
   let groupsLive = args.probe ? 0 : 2;
   const onGroupRetired = () => {
      if (--groupsLive === 0 && !sessionBroker().groupInUse(groupKey)) {
         retirePostgresGroupKey(groupKey);
      }
   };
   const member = sessionBroker().register<PgSession>({
      ...common,
      ...(args.probe ? {} : { onGroupRetired }),
      // A probe's session is closed after its statement, never kept, and its
      // statement logs in on its catalog connection's token, outside every pool.
      reuse: pooler === "none" && !args.probe,
      ...(args.probe ? { probe: true as const } : {}),
   });
   if (args.probe) {
      return new BrokeredPgPool(member, args.statementTimeoutMs);
   }
   const catalog = sessionBroker().register<PgSession>({
      ...common,
      role: "catalog",
      onGroupRetired,
      reuse: pooler === "none",
   });
   return new BrokeredPgPool(member, args.statementTimeoutMs, catalog);
}

/** A member no statement is lent from: it only declares its connection. */
const DECLARED: SessionDriver<PgSession> = {
   open: () =>
      Promise.reject(new Error("a declared connection opens no session")),
   reset: async () => undefined,
   lend: async () => undefined,
   cancel: async () => undefined,
   close: () => undefined,
   broken: () => true,
   isRefusal: () => false,
};

/**
 * Declare a configured connection before its first use, so /status lists it
 * from load. Opens no session. Returns how to withdraw the declaration.
 */
export function declarePostgresConnection(args: {
   connectionName: string;
   environment?: string;
   /** The connection's own pool sizes, which /status reports before it opens. */
   poolSizes?: { query?: number; build?: number };
}): () => Promise<void> {
   const member = sessionBroker().register<PgSession>({
      groupKey: "declared",
      connectionName: args.connectionName,
      ...(args.environment !== undefined
         ? { environment: args.environment }
         : {}),
      ...(args.poolSizes ? { poolSizes: args.poolSizes } : {}),
      reuse: false,
      declared: true,
      driver: DECLARED,
   });
   return () => member.close();
}

/**
 * Open a catalog read's own read-only transaction on a session that was
 * lent no lane settings (behind a transaction-mode pooler, a connection
 * test's), with the catalog lane's timeouts set for it alone: a pooler
 * keeps a transaction, and SET LOCAL with it, on one backend. The caller
 * rolls it back.
 */
export async function beginReadOnlyCatalogRead(
   client: { query(sql: string): Promise<unknown> },
   connectionStatementTimeoutMs: number | undefined,
): Promise<void> {
   await client.query("BEGIN READ ONLY");
   const timeout = lowerTimeout(
      laneStatementTimeoutMs("metadata"),
      connectionStatementTimeoutMs,
   );
   await client.query(
      [
         ...(timeout > 0 ? [`SET LOCAL statement_timeout = ${timeout}`] : []),
         `SET LOCAL lock_timeout = ${METADATA_LOCK_TIMEOUT_MS}`,
      ].join("; "),
   );
}
