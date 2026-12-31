// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one way to ask a connection for a schema. Every read outside the
 * connection drivers goes through here or through uncached_schema_read.ts,
 * which reads past the connection's schema cache
 * (schema_read_sites.spec.ts and the `no-restricted-syntax` lint hold it).
 *
 * Pure: reads only the connection it is handed.
 */

import type {
   Connection,
   FetchSchemaOptions,
   InfoConnection,
   SQLSchemaRequest,
   TableSourceDef,
} from "@malloydata/malloy";

/** A connection that reads tables' schemas. */
export type TableSchemaReader = Pick<InfoConnection, "fetchSchemaForTables">;
/** A connection that describes a `.sql()` source's output. */
export type SqlSchemaReader = Pick<InfoConnection, "fetchSchemaForSQLStruct">;

type TableSchemas = InfoConnection["fetchSchemaForTables"];
type SqlSchema = InfoConnection["fetchSchemaForSQLStruct"];
/** What answers a connection's two schema reads. */
export interface SchemaAnswers {
   tables: TableSchemas;
   sql: SqlSchema;
}

/** The schemas of `tables` (path by key), from the connection's cache where it holds them. */
export function readTableSchemas(
   connection: TableSchemaReader,
   tables: Record<string, string>,
   options: FetchSchemaOptions,
): ReturnType<TableSchemas> {
   return connection.fetchSchemaForTables(tables, options);
}

/** The schema of a `.sql()` source's output, as {@link readTableSchemas}. */
export function readSqlSchema(
   connection: SqlSchemaReader,
   sentence: SQLSchemaRequest,
   options: FetchSchemaOptions,
): ReturnType<SqlSchema> {
   return connection.fetchSchemaForSQLStruct(sentence, options);
}

/**
 * Drops `key` (a table's path, or `sqlKey` of a SQL text) from what a Malloy
 * connection remembers, if it does. A read that fails leaves the remembered schema
 * where it is, so what must not come back is dropped before it is read again.
 */
export function dropCachedSchema(connection: object, key: string): void {
   const cache = (connection as { schemaCache?: unknown }).schemaCache;
   if (cache !== null && typeof cache === "object") {
      delete (cache as Record<string, unknown>)[key];
   }
}

/** What a Malloy connection remembers of a table or an SQL text; a read that succeeds puts a new one there. */
type Remembered = { isUnread?: true };

/** What `connection` remembers of `key` (a table's path, or `sqlKey` of a SQL text). */
export function rememberedOf(
   connection: object,
   key: string,
): Remembered | undefined {
   const { schemaCache } = connection as {
      schemaCache?: Record<string, Remembered | undefined>;
   };
   return schemaCache?.[key];
}

/**
 * Marks what `connection` remembers of `key`, whose last read failed. The columns
 * stay: every version shares them, and an extract is planned from them while its
 * table is away. Only a compile check asks for the mark ({@link pastUnread}).
 */
export function markUnread(connection: object, key: string): void {
   const remembered = rememberedOf(connection, key);
   if (remembered) remembered.isUnread = true;
}

/** `options` for a compile check, which reads `key` again where its last read failed. */
export function pastUnread(
   connection: object,
   key: string,
   options: FetchSchemaOptions,
): FetchSchemaOptions {
   return rememberedOf(connection, key)?.isUnread
      ? { ...options, refreshTimestamp: nextRefreshTimestamp() }
      : options;
}

let lastRefreshTimestamp = 0;

/**
 * The `refreshTimestamp` that makes a read pass over what its connection
 * remembers. Malloy reads again only for one that is greater than the
 * remembered schema's own, so each is greater than the last: also for two in one
 * millisecond, and when the clock has stepped back.
 */
export function nextRefreshTimestamp(): number {
   lastRefreshTimestamp = Math.max(Date.now() + 1, lastRefreshTimestamp + 1);
   return lastRefreshTimestamp;
}

export function describesSql(
   connection: Partial<SqlSchemaReader>,
): connection is SqlSchemaReader {
   return connection.fetchSchemaForSQLStruct !== undefined;
}

/**
 * One table's schema as the driver answers it, past Malloy's cache. A driver
 * may answer a failed read with its message instead of throwing it.
 */
export function describeTable(
   connection: Connection,
   key: string,
   path: string,
): Promise<TableSourceDef | string | undefined> {
   return (
      connection as Connection & {
         fetchTableSchema(
            key: string,
            path: string,
         ): Promise<TableSourceDef | string | undefined>;
      }
   ).fetchTableSchema(key, path);
}

/** One SELECT's output, as {@link describeTable}. */
export function describeSelect(
   connection: Connection,
   sentence: { connection: string; selectStr: string },
): Promise<unknown> {
   return (
      connection as Connection & {
         fetchSelectSchema(sentence: {
            connection: string;
            selectStr: string;
         }): Promise<unknown>;
      }
   ).fetchSelectSchema(sentence);
}

/** `connection`, its schema reads answered by `tables` and `sql` and the rest of it as it is. */
export function withSchemaReads<C extends InfoConnection>(
   connection: C,
   answers: SchemaAnswers,
): C {
   return new Proxy(connection, {
      get(target, prop) {
         if (prop === "fetchSchemaForTables") return answers.tables;
         if (prop === "fetchSchemaForSQLStruct") return answers.sql;
         const value = Reflect.get(target, prop, target) as unknown;
         return typeof value === "function"
            ? (value as (...a: unknown[]) => unknown).bind(target)
            : value;
      },
   });
}
