// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The binding check's fresh schema reads (docs/inputs.md, §4): past a
 * connection's schema cache and without writing it, so a check never moves
 * what a later compile reads, and never compares against a cached schema.
 *
 * Pure: reads only the connection it is handed.
 */

import type { Connection, FetchSchemaOptions } from "@malloydata/malloy";

/**
 * A diagnostic read (the binding check's) past a connection's schema cache
 * and without writing it, so the check never moves what a later compile
 * reads: Malloy's own uncached fetches, on a connection whose cached fetch is
 * Malloy's base one. Undefined for a connection that overrides it (an
 * extract binding's), which is read as before.
 */
export function uncachedReader(conn: unknown):
   | {
        tables(tables: Record<string, string>): Promise<{
           schemas: Record<string, unknown>;
           errors: Record<string, string>;
        }>;
        sql(
           sentence: unknown,
        ): Promise<{ structDef?: unknown; error?: string }>;
     }
   | undefined {
   type Base = {
      checkSchemaCache?: unknown;
      fetchSchemaForTables?: unknown;
      fetchSchemaForSQLStruct?: unknown;
      fetchTableSchema?: (name: string, path: string) => Promise<unknown>;
      fetchSelectSchema?: (sentence: unknown) => Promise<unknown>;
   };
   const c = conn as Base | null;
   if (!c || typeof c !== "object") return undefined;
   // Malloy's BaseConnection is the prototype that defines checkSchemaCache.
   let base: Base | null = Object.getPrototypeOf(c) as Base | null;
   while (
      base &&
      !Object.prototype.hasOwnProperty.call(base, "checkSchemaCache")
   ) {
      base = Object.getPrototypeOf(base) as Base | null;
   }
   if (
      !base ||
      c.fetchSchemaForTables !== base.fetchSchemaForTables ||
      c.fetchSchemaForSQLStruct !== base.fetchSchemaForSQLStruct ||
      typeof c.fetchTableSchema !== "function" ||
      typeof c.fetchSelectSchema !== "function"
   ) {
      return undefined;
   }
   const fetchTable = c.fetchTableSchema.bind(c);
   const fetchSelect = c.fetchSelectSchema.bind(c);
   const answer = (value: unknown) =>
      typeof value === "string" ? { error: value } : { schema: value };
   return {
      async tables(tables) {
         const schemas: Record<string, unknown> = {};
         const errors: Record<string, string> = {};
         for (const [key, path] of Object.entries(tables)) {
            try {
               const a = answer(await fetchTable(key, path));
               if ("error" in a) errors[key] = a.error as string;
               else schemas[key] = a.schema;
            } catch (error) {
               errors[key] =
                  error instanceof Error ? error.message : String(error);
            }
         }
         return { schemas, errors };
      },
      async sql(sentence) {
         try {
            const a = answer(await fetchSelect(sentence));
            return "error" in a
               ? { error: a.error as string }
               : { structDef: a.schema };
         } catch (error) {
            return {
               error: error instanceof Error ? error.message : String(error),
            };
         }
      },
   };
}

/** A connection with a fresh read of its own (an extract binding's), which resolves a path as its fetch does. */
interface UncachedSchemaRead {
   uncachedSchemaRead(tables: Record<string, string>): Promise<{
      schemas: Record<string, unknown>;
      errors: Record<string, string>;
   }>;
   uncachedSqlRead(
      sentence: unknown,
   ): Promise<{ structDef?: unknown; error?: string }>;
}

export function hasUncachedSchemaRead(
   conn: unknown,
): conn is UncachedSchemaRead {
   const c = conn as Partial<UncachedSchemaRead> | null;
   return (
      !!c &&
      typeof c === "object" &&
      typeof c.uncachedSchemaRead === "function" &&
      typeof c.uncachedSqlRead === "function"
   );
}

/**
 * `tables` read on `conn`: fresh ({@link uncachedReader}) when `fresh` and
 * the connection allows it, else through its own fetch.
 */
export async function readTablesOn<
   C extends {
      fetchSchemaForTables(
         tables: Record<string, string>,
         options: never,
      ): Promise<{
         schemas: Record<string, unknown>;
         errors: Record<string, string>;
      }>;
   },
>(
   conn: C,
   tables: Record<string, string>,
   options: Parameters<C["fetchSchemaForTables"]>[1],
   fresh: boolean,
): Promise<{
   schemas: Record<string, unknown>;
   errors: Record<string, string>;
}> {
   const uncached = fresh ? uncachedReader(conn) : undefined;
   if (uncached) return uncached.tables(tables);
   return conn.fetchSchemaForTables(tables, options as never);
}

/** {@link readTablesOn} for an `.sql()` source's output. */
export async function readSqlOn<
   C extends {
      fetchSchemaForSQLStruct(
         sentence: never,
         options: never,
      ): Promise<{ structDef?: unknown; error?: string }>;
   },
>(
   conn: C,
   sentence: Parameters<C["fetchSchemaForSQLStruct"]>[0],
   options: Parameters<C["fetchSchemaForSQLStruct"]>[1],
   fresh: boolean,
): Promise<{ structDef?: unknown; error?: string }> {
   const uncached = fresh ? uncachedReader(conn) : undefined;
   if (uncached) return uncached.sql(sentence);
   return conn.fetchSchemaForSQLStruct(sentence as never, options as never);
}

/** `connection`, whose schemas are read again when last read before `readAt`. */
export function readSince(connection: Connection, readAt: number): Connection {
   return new Proxy(connection, {
      get(target, prop) {
         const value = Reflect.get(target, prop, target) as unknown;
         if (typeof value !== "function") return value;
         const call = value as (...a: unknown[]) => unknown;
         if (
            prop === "fetchSchemaForTables" ||
            prop === "fetchSchemaForSQLStruct"
         ) {
            return (asked: unknown, options?: FetchSchemaOptions) =>
               call.call(target, asked, {
                  refreshTimestamp: readAt,
                  ...options,
               });
         }
         return call.bind(target);
      },
   });
}
