// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Mutex } from "async-mutex";
import { Pool, type PoolClient, types } from "pg";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { StoreShape } from "../duckdb/schema_shape";
import { CatalogReachability } from "./catalog_health";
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

/** A parameter as the catalog writes it: a Date as its UTC ISO text. */
function param(value: unknown): unknown {
   return value instanceof Date ? value.toISOString() : value;
}

export interface PostgresCatalogOptions {
   /** Most sessions the catalog opens. */
   maxConnections?: number;
   /** How long a query waits to connect before it fails. */
   connectionTimeoutMillis?: number;
   /** The schema unqualified names resolve in; the server's default otherwise. */
   searchPath?: string;
}

/**
 * The catalog on a Postgres server (`catalog.url`). Its statements run one at
 * a time, as on the embedded `publisher.db`: the repositories were written for
 * a single writer whose reads and writes never interleave, and one process per
 * catalog is still the rule (docs/publisher-v1.md, open question 4).
 */
export class PostgresCatalogDriver implements CatalogDriver {
   readonly dialect = "postgres";
   private readonly pool: Pool;
   private readonly mutex = new Mutex();
   /** Whether the server answers, from each query's outcome and the pings. */
   readonly reachability = new CatalogReachability();

   constructor(
      private readonly url: string,
      options: PostgresCatalogOptions = {},
   ) {
      this.pool = new Pool({
         connectionString: url,
         max: options.maxConnections ?? 2,
         connectionTimeoutMillis: options.connectionTimeoutMillis ?? 10_000,
         application_name: "malloy-publisher-catalog",
         options:
            "-c TimeZone=UTC" +
            (options.searchPath ? ` -c search_path=${options.searchPath}` : ""),
         types: { getTypeParser: catalogTypeParser } as never,
      });
      // An idle session the server dropped surfaces here, with no caller to
      // tell; the next query opens a new one.
      this.pool.on("error", () => undefined);
   }

   async run(query: string, params?: unknown[]): Promise<void> {
      await this.all(query, params);
   }

   async all<T>(query: string, params?: unknown[]): Promise<T[]> {
      return this.mutex.runExclusive(() =>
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
         this.observed(() => this.pool.query("SELECT 1"))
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
      return this.mutex.runExclusive(async () => {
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
         try {
            await client.query("BEGIN");
            const result = await fn(tx);
            await client.query("COMMIT");
            return result;
         } catch (error) {
            await client.query("ROLLBACK").catch(() => undefined);
            throw error;
         } finally {
            client.release();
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

   async close(): Promise<void> {
      await this.pool.end();
   }
}
