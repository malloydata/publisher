// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomBytes } from "crypto";
import {
   Client,
   type ClientBase,
   type ClientConfig,
   Pool,
   type PoolClient,
   type QueryConfig,
   types,
} from "pg";
import { ServiceUnavailableError } from "../../errors";
import { logger } from "../../logger";
import { Lock, locks } from "../../service/locks";
import {
   StoreTransactionAbortedError,
   type CatalogDriver,
   type CatalogQueries,
} from "../catalog_driver";
import type { StoreShape } from "../duckdb/schema_shape";
import { CatalogReachability, isConnectionFailure } from "./catalog_health";
import { numberedParams } from "./numbered_params";
import { readPostgresShape } from "./postgres_shape";

// What the catalog's rows hold, read as the embedded DuckDB store returns them,
// so a repository reads the same value from either backend.
const OID = { int8: 20, json: 114, timestamp: 1114, jsonb: 3802 } as const;

function catalogTypeParser(oid: number): (value: string) => unknown {
   switch (oid) {
      case OID.int8:
         return (value) => BigInt(value);
      case OID.json:
      case OID.jsonb:
         return (value) => value;
      case OID.timestamp:
         // TIMESTAMP holds UTC wall time, as on the embedded store.
         return (value) => new Date(value.replace(" ", "T") + "Z");
      default:
         return types.getTypeParser(oid) as (value: string) => unknown;
   }
}

/**
 * The URL with its `options` parameter taken out, and that parameter: pg lets
 * a URL's options replace the pool's, which would drop the settings the
 * catalog relies on (TimeZone, and the scratch schema's search_path).
 */
function splitOptions(url: string): {
   connectionString: string;
   urlOptions: string;
} {
   let parsed: URL;
   try {
      parsed = new URL(url);
   } catch {
      return { connectionString: url, urlOptions: "" };
   }
   const urlOptions = parsed.searchParams.get("options") ?? "";
   parsed.searchParams.delete("options");
   return { connectionString: parsed.toString(), urlOptions };
}

/** A parameter as the catalog writes it: a Date as its UTC ISO text. */
function param(value: unknown): unknown {
   return value instanceof Date ? value.toISOString() : value;
}

/**
 * Whether `query` only reads. Anything else is a write, which runs on the
 * session that holds the store's lock ({@link PostgresCatalogDriver}); one
 * misread as a write only runs there needlessly.
 */
export function isReadQuery(query: string): boolean {
   return (
      /^\s*(SELECT|WITH)\b/i.test(query) &&
      !/\b(INSERT|UPDATE|DELETE|MERGE)\b/i.test(query)
   );
}

/** The store's lock, as the key every process of one store shares. */
const STORE_LOCK_KEY =
   "hashtext('malloy-publisher:' || current_schema())::bigint";

/** A bigint advisory key held: Postgres splits it over classid and objid, with objsubid 1. */
const heldKey = (l: string) => `
   ${l}.locktype = 'advisory' AND ${l}.granted AND ${l}.objsubid = 1
     AND ${l}.database = (SELECT oid FROM pg_database WHERE datname = current_database())
     AND ((${l}.classid::bigint << 32) | ${l}.objid::bigint)`;

/**
 * Whether the session `l` also holds one of the marks in $1: advisory locks
 * on random keys, which this driver takes with the store's lock to know its
 * own sessions by. A pid and a start time do not tell them apart: a pooler
 * gives one database session to one server after another, and its reset
 * (`DISCARD ALL`) lets go of the mark as of the lock.
 */
const HOLDS_A_MARK = `EXISTS (
   SELECT 1 FROM pg_locks m WHERE m.pid = l.pid AND ${heldKey("m")} = ANY($1::bigint[]))`;

/** The session holding the store's lock; `exited` once that session is gone. */
const STORE_LOCK_HOLDER = `
   SELECT a.pid IS NULL AS exited, ${HOLDS_A_MARK} AS ours
   FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid = l.pid
   WHERE ${heldKey("l")} = ${STORE_LOCK_KEY}`;

/**
 * End the session holding the store's lock if it is still this driver's own:
 * found and ended in one statement, as it may be another's a moment later.
 * Postgres hides a session's start from a role without the login role's
 * privileges (a login that sets another role), which may not end it either:
 * such a session is waited for.
 */
const END_OWN_HOLDER = `
   SELECT pg_terminate_backend(l.pid)
   FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
   WHERE ${heldKey("l")} = ${STORE_LOCK_KEY}
     AND a.backend_start IS NOT NULL AND ${HOLDS_A_MARK}`;

/** A write refused because this server does not hold the store's lock. The boot waits on it. */
export class StoreLockUnavailableError extends ServiceUnavailableError {}

/**
 * Whether a start that failed with `error` waits and tries again: the server
 * could not be reached, or the store's lock was lost part way, to another
 * process or to this one's own old session. Code that wraps an error while the
 * store opens must pass these on as they are.
 */
export function startWaitsOut(error: unknown): boolean {
   return (
      isConnectionFailure(error) || error instanceof StoreLockUnavailableError
   );
}

/** How long a close waits for the statement in progress. */
const CLOSE_DRAIN_MS = 5_000;

/** How often, and how many times, a retake waits for this server's own old session to go. */
const OWN_SESSION_RETRY_MS = 200;
const OWN_SESSION_RETRIES = 10;

interface PostgresCatalogOptions {
   /** Most sessions the catalog opens. */
   maxConnections?: number;
   /** How long a query waits to connect before it fails. */
   connectionTimeoutMillis?: number;
   /**
    * How long a statement waits for the server's answer before it fails and
    * its session is closed: a server that stops answering on an open
    * connection must not hold the statement queue, or readiness, forever.
    */
   queryTimeoutMillis?: number;
   /** The schema unqualified names resolve in; the server's default otherwise. */
   searchPath?: string;
}

/**
 * The catalog on a Postgres server (`store.postgresUrl`). Its statements run one at
 * a time, as on the embedded `publisher.db`: the repositories were written for
 * a single writer whose reads and writes never interleave, and one process per
 * catalog is still the rule (docs/publisher-v1.md, open question 4).
 *
 * Once this driver has taken the store's lock ({@link holdStoreLock}), every
 * write runs on the session that holds it, so no write can land after the
 * lock is gone: when that session drops, the lock and the means to write go
 * together. The next write, or the next ping, takes the lock back first. If
 * another process took it meanwhile, the store is that process's: every write
 * here is refused from then on, and the server stays not ready until it is
 * restarted, because what it holds in memory no longer matches the store.
 * Before {@link opened}, a lost lock fails the statement instead, and the boot
 * starts over: another process may have migrated the store meanwhile.
 */
export class PostgresCatalogDriver implements CatalogDriver {
   readonly dialect = "postgres";
   private readonly pool: Pool;
   /** How every session of this catalog connects: the pool's and the lock's. */
   private readonly sessionConfig: ClientConfig;
   /** The session holding the store's lock, once taken. */
   private storeLock: Client | null = null;
   /** Set once this driver has held the lock: writes then need it. */
   private lockRequired = false;
   /** Whether the boot finished opening the store ({@link opened}). */
   private open = false;
   /** Another process holds the store's lock that this one lost. Final. */
   private takenOver = false;
   private closed = false;
   /**
    * The marks of this driver's sessions that hold the lock or may
    * ({@link HOLDS_A_MARK}), to tell its own old one from another process's.
    */
   private readonly lockMarks = new Set<string>();
   /** Told once, when another process turns out to hold the store. */
   onTakenOver: (() => void) | null = null;
   /** The store's own connection (`storeConn`, rank 95): one query at a time. */
   private readonly mutex = new Lock("storeConn", "postgres");
   /** Whether the server answers, from each query's outcome and the pings. */
   readonly reachability = new CatalogReachability();

   constructor(
      private readonly url: string,
      options: PostgresCatalogOptions = {},
   ) {
      const { connectionString, urlOptions } = splitOptions(url);
      this.sessionConfig = {
         connectionString,
         // Short enough that a boot attempt against an unreachable server ends
         // well inside a shutdown's budget.
         connectionTimeoutMillis: options.connectionTimeoutMillis ?? 5_000,
         query_timeout: options.queryTimeoutMillis ?? 30_000,
         application_name: "malloy-publisher-catalog",
         // The URL's own options first, so the settings the catalog relies
         // on, given after them, win.
         options: [
            urlOptions,
            "-c TimeZone=UTC",
            options.searchPath ? `-c search_path=${options.searchPath}` : "",
         ]
            .filter(Boolean)
            .join(" "),
         types: { getTypeParser: catalogTypeParser } as never,
      };
      this.pool = new Pool({
         ...this.sessionConfig,
         max: options.maxConnections ?? 2,
      });
      // An idle session the server dropped surfaces here, with no caller to
      // tell; the next query opens a new one.
      this.pool.on("error", () => undefined);
   }

   async run(query: string, params?: unknown[]): Promise<void> {
      await this.all(query, params);
   }

   async all<T>(query: string, params?: unknown[]): Promise<T[]> {
      return this.mutex.run(() =>
         this.observed(async () => {
            const held = isReadQuery(query) ? null : await this.writeSession();
            const text = numberedParams(query);
            const values = (params ?? []).map(param);
            if (!held) return (await this.pool.query(text, values)).rows as T[];
            try {
               return (await held.query(text, values)).rows as T[];
            } catch (error) {
               if (isConnectionFailure(error)) this.dropLock(held, error);
               throw error;
            }
         }),
      );
   }

   /** Run `fn`, recording whether the server answered. */
   private async observed<T>(fn: () => Promise<T>): Promise<T> {
      try {
         const result = await fn();
         this.reachability.succeeded();
         return result;
      } catch (error) {
         this.reachability.failed(error);
         throw error;
      }
   }

   /**
    * Ask the server for `SELECT 1` every `intervalMs`, so an outage is seen
    * while nothing queries the catalog, and its end too. Outside the
    * statement queue, so a long transaction does not delay it. Returns the
    * stop function.
    */
   startHealthPing(intervalMs = 5_000): () => void {
      let pinging = false;
      const timer = setInterval(() => {
         if (pinging) return;
         pinging = true;
         this.observed(() =>
            // Bounded by the interval, so a ping the server never answers
            // reports the outage by the next tick.
            this.pool.query({
               text: "SELECT 1",
               // pg reads it per query (client.js); its types do not list it.
               query_timeout: intervalMs,
            } as QueryConfig),
         )
            .catch(() => undefined)
            .finally(() => {
               pinging = false;
            });
         locks.detach(() => this.checkLock(intervalMs));
      }, intervalMs);
      timer.unref?.();
      return () => clearInterval(timer);
   }

   async get<T>(query: string, params?: unknown[]): Promise<T | null> {
      const rows = await this.all<T>(query, params);
      return rows.length > 0 ? rows[0] : null;
   }

   async transaction<T>(fn: (tx: CatalogQueries) => Promise<T>): Promise<T> {
      return this.mutex.run(async () => {
         const held = await this.observed(() => this.writeSession());
         const pooled: PoolClient | null = held
            ? null
            : await this.observed(() => this.pool.connect());
         const client: ClientBase = (held ?? pooled)!;
         let firstFailure: unknown;
         const all = async <R>(query: string, params?: unknown[]) => {
            try {
               const { rows } = await client.query(
                  numberedParams(query),
                  (params ?? []).map(param),
               );
               return rows as R[];
            } catch (error) {
               firstFailure ??= error;
               throw error;
            }
         };
         const tx: CatalogQueries = {
            run: async (query, params) => {
               await all(query, params);
            },
            all,
            get: async <R>(query: string, params?: unknown[]) => {
               const rows = await all<R>(query, params);
               return rows.length > 0 ? rows[0] : null;
            },
         };
         let broken: Error | undefined;
         // A checked-out session that the server drops (a restart, a
         // failover) emits 'error' on the client, which the pool listens for
         // only while the session is idle: unheard, it would end the process.
         const onClientError = (error: Error) => {
            broken = error;
            this.reachability.failed(error);
         };
         client.on("error", onClientError);
         try {
            await client.query("BEGIN");
            const result = await fn(tx);
            const { command } = await client.query("COMMIT");
            this.reachability.succeeded();
            // Postgres answers the COMMIT of a transaction a failed statement
            // aborted with the tag ROLLBACK, not with an error.
            if (command === "ROLLBACK") {
               throw new StoreTransactionAbortedError(firstFailure);
            }
            return result;
         } catch (error) {
            if (broken || isConnectionFailure(error)) {
               // A session that timed out or dropped is closed, not reused.
               broken ??= error as Error;
               this.reachability.failed(error);
            } else {
               await client.query("ROLLBACK").catch((rollbackError: Error) => {
                  // Still inside the failed transaction: close it.
                  broken = rollbackError;
               });
            }
            throw error;
         } finally {
            client.off("error", onClientError);
            pooled?.release(broken);
            if (held && broken) this.dropLock(held, broken);
         }
      });
   }

   isUniqueViolation(err: unknown, column?: string): boolean {
      const e = err as { code?: unknown; detail?: unknown } | null;
      if (e?.code !== "23505") return false;
      // Postgres names the key in the detail: `Key (col)=(v) already exists.`
      return (
         column === undefined ||
         (typeof e.detail === "string" &&
            e.detail.startsWith(`Key (${column})=`))
      );
   }

   /** This catalog's tables, columns and constraints (the shape check). */
   readShape(): Promise<StoreShape> {
      return readPostgresShape(this);
   }

   /**
    * The shape `create` gives an empty catalog: run in a throwaway schema on
    * this server, so it is compared with a shape Postgres spelled the same way,
    * and dropped before this returns.
    */
   async shapeOfFreshStore(
      create: (scratch: CatalogDriver) => Promise<void>,
   ): Promise<StoreShape> {
      const schema = `publisher_shape_${process.pid}_${Date.now()}`;
      await this.run(`CREATE SCHEMA "${schema}"`);
      const scratch = new PostgresCatalogDriver(this.url, {
         maxConnections: 1,
         searchPath: schema,
      });
      try {
         await create(scratch);
         return await scratch.readShape();
      } finally {
         await scratch.close().catch(() => undefined);
         await this.run(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      }
   }

   /**
    * Take the store's lock on a session of its own, held until close: what
    * DuckDB's file lock is for `publisher.db`, the rule that one process
    * opens a store (the open sweep counts on it: run_lease.ts). False, with
    * nothing held, when another process holds it. Keyed on the schema, so
    * two stores in one database do not share it.
    */
   async holdStoreLock(): Promise<boolean> {
      // Through observed(), so a server that cannot be reached here is the
      // outage readiness reports, as for any other statement.
      return this.mutex.run(() =>
         this.observed(
            async () =>
               this.storeLock !== null || (await this.takeLock()) === "held",
         ),
      );
   }

   /**
    * The boot has migrated the store and goes on to read it: from here,
    * another process taking the store is final.
    */
   opened(): void {
      this.open = true;
   }

   /**
    * Whether this driver may write: it holds the store's lock, or never took
    * one (a spec, the scratch schema). False from the moment the lock's session
    * drops until the lock is back.
    */
   get holdsStore(): boolean {
      return !this.lockRequired || this.storeLock !== null;
   }

   /**
    * One try at the lock on a new session. `ours`: the server still has this
    * driver's own dropped session, which is told to end. `other`: another
    * process holds it. `gone`: whoever held it let go before it could be read.
    */
   private async takeLock(): Promise<"held" | "ours" | "other" | "gone"> {
      const session = new Client(this.sessionConfig);
      let failure: Error | undefined;
      session.on("error", (error: Error) => {
         failure = error;
         // The server dropped the session, and the lock with it.
         this.dropLock(session, error);
      });
      let result: "held" | "ours" | "other" | "gone";
      try {
         await session.connect();
         // Kept before the try, so a lock whose answer never arrives is
         // still known as this driver's own.
         const mark = randomBytes(8).readBigInt64BE().toString();
         this.lockMarks.add(mark);
         const { rows } = await session.query(
            `SELECT pg_try_advisory_lock($1::bigint) AS marked, pg_try_advisory_lock(${STORE_LOCK_KEY}) AS held`,
            [mark],
         );
         if (rows[0]?.held === true) {
            // It dropped, or the store closed, before the lock could be kept.
            if (failure) throw failure;
            if (this.closed) throw new Error("The Postgres store is closed");
            this.storeLock = session;
            this.lockRequired = true;
            this.lockMarks.clear();
            this.lockMarks.add(mark);
            return "held";
         }
         this.lockMarks.delete(mark);
         const marks = [...this.lockMarks];
         const holder = (await session.query(STORE_LOCK_HOLDER, [marks]))
            .rows[0] as { exited: boolean; ours: boolean } | undefined;
         if (!holder || holder.exited) result = "gone";
         else result = holder.ours ? "ours" : "other";
         if (result === "ours") await session.query(END_OWN_HOLDER, [marks]);
      } catch (error) {
         endQuietly(session);
         throw error;
      }
      endQuietly(session);
      return result;
   }

   /**
    * The session to write on, holding the store's lock, which is taken back
    * first when it was lost; null when this driver never took one. Throws
    * when the lock cannot be had. Under the statement lock.
    */
   private async writeSession(): Promise<Client | null> {
      if (!this.lockRequired) return null;
      if (this.closed) throw new Error("The Postgres store is closed");
      if (this.takenOver) throw storeTakenOver();
      if (!this.storeLock && !this.open) {
         throw new StoreLockUnavailableError(
            "This server lost the Postgres store's lock while opening the store.",
         );
      }
      for (let attempt = 0; !this.storeLock; attempt++) {
         const outcome = await this.takeLock();
         if (this.closed) throw new Error("The Postgres store is closed");
         if (outcome === "held") {
            logger.info("Took the Postgres store's lock back");
            break;
         }
         if (outcome === "other") {
            this.takenOver = true;
            logger.error(
               "Another Publisher process took this Postgres store after this one lost its lock; this server stays not ready and refuses writes until it is restarted",
            );
            this.onTakenOver?.();
            throw storeTakenOver();
         }
         if (attempt >= OWN_SESSION_RETRIES) {
            throw new StoreLockUnavailableError(
               "The Postgres store's lock is still held by this server's earlier session, so the write was refused. Try again.",
            );
         }
         await new Promise((resolve) =>
            setTimeout(resolve, OWN_SESSION_RETRY_MS),
         );
      }
      return this.storeLock;
   }

   /** Forget `session`'s lock, if it is the one held, and start taking it back. */
   private dropLock(session: Client, error: unknown): void {
      if (this.storeLock !== session) return;
      this.storeLock = null;
      endQuietly(session);
      if (this.closed) return;
      logger.warn(
         "Lost the Postgres store's lock; taking it back before the next write",
         { code: "store_lock_lost", error: (error as Error).message },
      );
      // Apart from the statement that found it, whose lock it would wait on.
      locks.detach(() => this.checkLock());
   }

   /** The check in progress, so pings do not queue behind a long transaction. */
   private checkingLock = false;

   /**
    * Prove the lock's session still answers, and take the lock back when it
    * does not, so a session dropped without a word is noticed and an idle
    * server is ready again without waiting for a write.
    */
   private async checkLock(timeoutMs = 5_000): Promise<void> {
      if (this.checkingLock || !this.lockRequired || this.takenOver) return;
      this.checkingLock = true;
      try {
         await this.mutex.run(async () => {
            if (this.closed) return;
            const session = await this.writeSession();
            if (!session) return;
            const probe = () =>
               session.query({
                  text: "SELECT 1",
                  query_timeout: timeoutMs,
               } as QueryConfig);
            // Twice: after this process was itself blocked past the timeout,
            // the first times out with its answer waiting to be read.
            await probe()
               .catch(probe)
               .catch((error: unknown) => this.dropLock(session, error));
         });
      } catch {
         // Said where it happened (the outage, or the takeover); the
         // next ping tries again.
      } finally {
         this.checkingLock = false;
      }
   }

   async close(): Promise<void> {
      this.closed = true;
      // The statement in progress may be a write on the lock's session, which
      // ending it would cut off. Those queued behind it are refused.
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
         this.mutex.run(async () => undefined),
         new Promise<void>((resolve) => {
            timer = setTimeout(resolve, CLOSE_DRAIN_MS);
         }),
      ]).finally(() => clearTimeout(timer));
      const lock = this.storeLock;
      this.storeLock = null;
      // Ending the session releases the lock.
      await lock?.end().catch(() => undefined);
      await this.pool.end();
   }
}

function storeTakenOver(): StoreLockUnavailableError {
   return new StoreLockUnavailableError(
      "Another Publisher process holds this server's Postgres store, so the write was refused. Restart this server to open the store again once the other has stopped.",
   );
}

/** End `session` without waiting: one that stopped answering never says goodbye. */
function endQuietly(session: Client): void {
   void session.end().catch(() => undefined);
}
