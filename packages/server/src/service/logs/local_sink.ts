// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomUUID } from "crypto";
import {
   runAsInternalStatement,
   runInternalSQL,
   runInternalStatement,
} from "../duckdb/duckdb_lockdown";
import { duckdbStringExpression, quoteIdentifier } from "../core/quoting";
import type { LogSink, Row } from "./log_store";
import {
   type Column,
   type ColumnType,
   COMMON_COLUMNS,
   EVENT_TABLES,
   SERVER_TABLES,
} from "./tables";

/**
 * The store's schema version. Raise it with every change to the tables;
 * {@link LocalSink.open} adds what an older store lacks.
 */
export const STORE_SCHEMA_VERSION = 1;

/**
 * The oldest schema version that can still read and write a store at
 * {@link STORE_SCHEMA_VERSION}. Leave it when a change only adds tables or
 * columns, since an older server names its columns and ignores the rest; raise
 * it to {@link STORE_SCHEMA_VERSION} when a change drops or retypes one. A
 * store a newer server wrote is opened when this server is at least the
 * store's own value, so rolling back past an additive change keeps working.
 */
export const STORE_COMPATIBLE_WITH = 1;

/** The table holding the store's own facts: its schema version and server id. */
const META_TABLE = '"main"."logs_meta"';

/** Rows per INSERT statement. */
const ROWS_PER_INSERT = 250;

/** Runs one SQL statement. The built-in environment's `logs` DuckDB connection. */
export interface SqlRunner {
   runSQL(
      sql: string,
      options?: { rowLimit: number },
   ): Promise<{ rows: unknown[] }>;
}

/**
 * A runner that looks its connection up for every statement. An environment
 * rebuilds a connection it evicted on the next lookup, so a sink holding one
 * connection would keep writing to a closed one until the server restarts.
 */
export function lookedUpEachTime(lookup: () => Promise<SqlRunner>): SqlRunner {
   return {
      runSQL: async (sql, options) => (await lookup()).runSQL(sql, options),
   };
}

/**
 * The store's statements, each admitted as Publisher's own by the
 * connection's lockdown, which otherwise refuses any statement naming
 * `query` (DuckDB's function that runs SQL from text) anywhere in it, a
 * stored value included: `server.query` is a table here, and a tool call's
 * arguments carry the word.
 */
interface Run {
   /** A statement whose rows are not read (CREATE, ALTER, INSERT). */
   exec(sql: string): Promise<void>;
   /** A read, bounded as every internal read is. */
   read(sql: string): Promise<{ rows: unknown[] }>;
   /** A DELETE, answering the count DuckDB reports in its one row. */
   deleted(sql: string): Promise<number>;
}

function internal(runner: SqlRunner): Run {
   return {
      exec: (sql) => runInternalStatement(runner, sql),
      read: (sql) => runInternalSQL(runner, sql),
      deleted: (sql) =>
         runAsInternalStatement(sql, async () => {
            const result = await runner.runSQL(sql, { rowLimit: 1 });
            const first = result.rows[0] as Record<string, unknown> | undefined;
            const count = first ? Number(Object.values(first)[0]) : 0;
            return Number.isFinite(count) ? count : 0;
         }),
   };
}

export class LogStoreSchemaError extends Error {
   constructor(stored: number, compatibleWith: number) {
      super(
         `The logs store was written by a newer Publisher (store schema ${stored}, readable from schema ${compatibleWith}; this server reads ${STORE_SCHEMA_VERSION}). ` +
            `Fix: run the newer server, or move publisher_data/logs/logs.duckdb aside to start an empty store.`,
      );
      this.name = "LogStoreSchemaError";
   }
}

const SQL_TYPE: Record<ColumnType, string> = {
   varchar: "VARCHAR",
   boolean: "BOOLEAN",
   integer: "INTEGER",
   bigint: "BIGINT",
   double: "DOUBLE",
   timestamptz: "TIMESTAMPTZ",
   json: "JSON",
   "varchar[]": "VARCHAR[]",
};

/** Every column of `table`, the common ones first. */
function columnsOf(table: string): readonly Column[] {
   const entry = Object.values(EVENT_TABLES).find((t) => t.table === table);
   if (!entry) throw new Error(`Unknown logs table '${table}'`);
   return [...COMMON_COLUMNS, ...entry.columns];
}

/**
 * The logs store as a DuckDB file, written through the built-in environment's
 * `logs` connection: the same connection the `logs` package reads, since one
 * process may hold only one DuckDB instance per file. Every statement is one
 * statement, as the connection's lockdown requires, and each INSERT is atomic
 * on its own; there is no transaction across tables, because a transaction
 * on the shared connection would take in the queries running beside it.
 */
export class LocalSink implements LogSink {
   private constructor(
      private readonly run: Run,
      readonly serverId: string,
   ) {}

   /**
    * Migrate the store and open it. Throws {@link LogStoreSchemaError} for a
    * store a newer server wrote with a change this server cannot read.
    */
   static async open(connection: SqlRunner): Promise<LocalSink> {
      const run = internal(connection);
      await run.exec(
         `CREATE TABLE IF NOT EXISTS ${META_TABLE} (key VARCHAR PRIMARY KEY, value VARCHAR)`,
      );
      const meta = await readMeta(run);
      const stored = Number(meta.get("schema_version") ?? 0);
      const newer = stored > STORE_SCHEMA_VERSION;
      if (newer) {
         // A store from before this key was written reads as needing its own version.
         const compatibleWith = Number(meta.get("compatible_with") ?? stored);
         if (compatibleWith > STORE_SCHEMA_VERSION) {
            throw new LogStoreSchemaError(stored, compatibleWith);
         }
      }
      await run.exec(`CREATE SCHEMA IF NOT EXISTS ${quoted("server")}`);
      for (const table of SERVER_TABLES) {
         const columns = columnsOf(table);
         await run.exec(
            `CREATE TABLE IF NOT EXISTS ${quotedTable(table)} (${columns
               .map(
                  (column) =>
                     `${quoted(column.name)} ${SQL_TYPE[column.type]}${column.name === "event_id" ? " PRIMARY KEY" : ""}`,
               )
               .join(", ")})`,
         );
         // A store an older server wrote gains the columns it lacks; none is
         // dropped or retyped.
         for (const column of columns) {
            await run.exec(
               `ALTER TABLE ${quotedTable(table)} ADD COLUMN IF NOT EXISTS ${quoted(column.name)} ${SQL_TYPE[column.type]}`,
            );
         }
      }
      let serverId = meta.get("server_id");
      if (!serverId) {
         serverId = randomUUID();
         await setMeta(run, "server_id", serverId);
      }
      // A newer store keeps its own version: this server only adds to it.
      if (!newer && stored !== STORE_SCHEMA_VERSION) {
         await setMeta(run, "schema_version", String(STORE_SCHEMA_VERSION));
         await setMeta(run, "compatible_with", String(STORE_COMPATIBLE_WITH));
      }
      return new LocalSink(run, serverId);
   }

   async write(table: string, rows: readonly Row[]): Promise<void> {
      const columns = columnsOf(table);
      const names = columns.map((column) => quoted(column.name)).join(", ");
      for (let i = 0; i < rows.length; i += ROWS_PER_INSERT) {
         const values = rows
            .slice(i, i + ROWS_PER_INSERT)
            .map(
               (row) =>
                  `(${columns
                     .map((column) => literal(column, row[column.name]))
                     .join(", ")})`,
            )
            .join(",\n");
         await this.run.exec(
            `INSERT OR REPLACE INTO ${quotedTable(table)} (${names}) VALUES ${values}`,
         );
      }
   }

   async prune(olderThan: Date): Promise<number> {
      let deleted = 0;
      // Only the tables this server owns, each by name: another schema in the
      // store (rows other writers keep) is never pruned here.
      for (const table of SERVER_TABLES) {
         deleted += await this.run.deleted(
            `DELETE FROM ${quotedTable(table)} WHERE recorded_at < ${stringLiteral(olderThan.toISOString())}::TIMESTAMPTZ`,
         );
      }
      return deleted;
   }
}

async function readMeta(run: Run): Promise<Map<string, string>> {
   const result = await run.read(`SELECT key, value FROM ${META_TABLE}`);
   return new Map(
      (result.rows as { key: string; value: string }[]).map((row) => [
         row.key,
         row.value,
      ]),
   );
}

function setMeta(run: Run, key: string, value: string) {
   return run.exec(
      `INSERT OR REPLACE INTO ${META_TABLE} VALUES (${stringLiteral(key)}, ${stringLiteral(value)})`,
   );
}

function quoted(identifier: string): string {
   return quoteIdentifier(identifier, "duckdb");
}

/**
 * `schema.table` with each part quoted. Always quoted: the connection's
 * lockdown refuses a bare `query`, DuckDB's function that runs SQL from text,
 * and `server.query` is a table here.
 */
function quotedTable(table: string): string {
   return table.split(".").map(quoted).join(".");
}

/** `text` as a DuckDB string, safe from the connector's statement split. */
export const stringLiteral = duckdbStringExpression;

function literal(column: Column, value: unknown): string {
   if (value === undefined || value === null) return "NULL";
   switch (column.type) {
      case "varchar":
         return stringLiteral(String(value));
      case "json":
         return `${stringLiteral(String(value))}::JSON`;
      case "timestamptz":
         return `${stringLiteral(String(value))}::TIMESTAMPTZ`;
      case "boolean":
         return value === true ? "TRUE" : "FALSE";
      case "integer":
      case "bigint":
      case "double": {
         const n = Number(value);
         return Number.isFinite(n) ? String(n) : "NULL";
      }
      case "varchar[]":
         return `[${(value as unknown[])
            .map((v) => stringLiteral(String(v)))
            .join(", ")}]::VARCHAR[]`;
   }
}
