// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   Client,
   type ClientConfig,
   Pool,
   type PoolClient,
   type QueryConfig,
   types,
} from "pg";
import { logger } from "../../logger";
import { Lock } from "../../service/locks";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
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

export interface PostgresCatalogOptions {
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
 */
export class PostgresCatalogDriver implements CatalogDriver {
   readonly dialect = "postgres";
   private readonly pool: Pool;
   /** How every session of this catalog connects: the pool's and the lock's. */
   private readonly sessionConfig: ClientConfig;
   /** The session holding the store's lock, once taken. */
   private storeLock: Client | null = null;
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
            const result = await this.pool.query(
               numberedParams(query),
               (params ?? []).map(param),
            );
            return result.rows as T[];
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
         const client: PoolClient = await this.observed(() =>
            this.pool.connect(),
         );
         const all = async <R>(query: string, params?: unknown[]) =>
            (
               await client.query(
                  numberedParams(query),
                  (params ?? []).map(param),
               )
            ).rows as R[];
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
            await client.query("COMMIT");
            this.reachability.succeeded();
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
            client.release(broken);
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
      if (this.storeLock) return true;
      const session = new Client(this.sessionConfig);
      session.on("error", (error) => {
         if (this.storeLock !== session) return;
         // The server dropped the session, and the lock with it.
         this.storeLock = null;
         logger.warn(
            "Lost the Postgres store's lock: another process could open the store",
            { code: "store_lock_lost", error: (error as Error).message },
         );
      });
      // Through observed(), so a server that cannot be reached here is the
      // outage readiness reports, as for any other statement.
      return this.observed(async () => {
         try {
            await session.connect();
            const { rows } = await session.query(
               "SELECT pg_try_advisory_lock(hashtext('malloy-publisher:' || current_schema())) AS held",
            );
            if (rows[0]?.held === true) {
               this.storeLock = session;
               return true;
            }
         } catch (error) {
            await session.end().catch(() => undefined);
            throw error;
         }
         await session.end().catch(() => undefined);
         return false;
      });
   }

   async close(): Promise<void> {
      const lock = this.storeLock;
      this.storeLock = null;
      // Ending the session releases the lock.
      await lock?.end().catch(() => undefined);
      await this.pool.end();
   }
}
