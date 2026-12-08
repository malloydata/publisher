// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomUUID } from "crypto";
import { runInternalSQL } from "../duckdb_lockdown";
import { DUCKDB_STATEMENT_SEPARATOR } from "../single_select";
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
 * {@link LocalSink.open} adds what an older store lacks and refuses a store a
 * newer server wrote.
 */
export const STORE_SCHEMA_VERSION = 1;

/** The table holding the store's own facts: its schema version and server id. */
const META_TABLE = '"main"."logs_meta"';

/** Rows per INSERT statement. */
const ROWS_PER_INSERT = 250;

/** Runs one SQL statement. The built-in environment's `logs` DuckDB connection. */
export interface SqlRunner {
   runSQL(sql: string): Promise<{ rows: unknown[] }>;
}

/**
 * `runner` with each statement admitted as Publisher's own by the
 * connection's lockdown, which otherwise refuses any statement naming
 * `query` (DuckDB's function that runs SQL from text) anywhere in it, a
 * stored value included: `server.query` is a table here, and a tool call's
 * arguments carry the word.
 */
function internal(runner: SqlRunner): SqlRunner {
   return { runSQL: (sql) => runInternalSQL(runner, sql) };
}

export class LogStoreSchemaError extends Error {
   constructor(stored: number) {
      super(
         `The logs store was written by a newer Publisher (store schema ${stored}, this server reads ${STORE_SCHEMA_VERSION}). ` +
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
      private readonly runner: SqlRunner,
      readonly serverId: string,
   ) {}

   /** Migrate the store and open it. Throws {@link LogStoreSchemaError} for a store a newer server wrote. */
   static async open(connection: SqlRunner): Promise<LocalSink> {
      const runner = internal(connection);
      await runner.runSQL(
         `CREATE TABLE IF NOT EXISTS ${META_TABLE} (key VARCHAR PRIMARY KEY, value VARCHAR)`,
      );
      const meta = await readMeta(runner);
      const stored = Number(meta.get("schema_version") ?? 0);
      if (stored > STORE_SCHEMA_VERSION) throw new LogStoreSchemaError(stored);
      await runner.runSQL(`CREATE SCHEMA IF NOT EXISTS ${quoted("server")}`);
      for (const table of SERVER_TABLES) {
         const columns = columnsOf(table);
         await runner.runSQL(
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
            await runner.runSQL(
               `ALTER TABLE ${quotedTable(table)} ADD COLUMN IF NOT EXISTS ${quoted(column.name)} ${SQL_TYPE[column.type]}`,
            );
         }
      }
      let serverId = meta.get("server_id");
      if (!serverId) {
         serverId = randomUUID();
         await setMeta(runner, "server_id", serverId);
      }
      if (stored !== STORE_SCHEMA_VERSION) {
         await setMeta(runner, "schema_version", String(STORE_SCHEMA_VERSION));
      }
      return new LocalSink(runner, serverId);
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
         await this.runner.runSQL(
            `INSERT OR REPLACE INTO ${quotedTable(table)} (${names}) VALUES ${values}`,
         );
      }
   }

   async prune(olderThan: Date): Promise<number> {
      let deleted = 0;
      // Only the tables this server owns, each by name: another schema in the
      // store (rows other writers keep) is never pruned here.
      for (const table of SERVER_TABLES) {
         const result = await this.runner.runSQL(
            `DELETE FROM ${quotedTable(table)} WHERE recorded_at < ${stringLiteral(olderThan.toISOString())}::TIMESTAMPTZ`,
         );
         const first = result.rows[0] as Record<string, unknown> | undefined;
         const count = first ? Number(Object.values(first)[0]) : 0;
         if (Number.isFinite(count)) deleted += count;
      }
      return deleted;
   }
}

async function readMeta(runner: SqlRunner): Promise<Map<string, string>> {
   const result = await runner.runSQL(`SELECT key, value FROM ${META_TABLE}`);
   return new Map(
      (result.rows as { key: string; value: string }[]).map((row) => [
         row.key,
         row.value,
      ]),
   );
}

function setMeta(runner: SqlRunner, key: string, value: string) {
   return runner.runSQL(
      `INSERT OR REPLACE INTO ${META_TABLE} VALUES (${stringLiteral(key)}, ${stringLiteral(value)})`,
   );
}

function quoted(identifier: string): string {
   return `"${identifier.replaceAll('"', '""')}"`;
}

/**
 * `schema.table` with each part quoted. Always quoted: the connection's
 * lockdown refuses a bare `query`, DuckDB's function that runs SQL from text,
 * and `server.query` is a table here.
 */
function quotedTable(table: string): string {
   return table.split(".").map(quoted).join(".");
}

/**
 * `text` as a SQL string literal. The DuckDB connector splits a statement
 * wherever it finds its separator comment, even inside a literal, so text
 * holding it is written as two literals joined, which reads back the same.
 */
export function stringLiteral(text: string): string {
   const [head] = DUCKDB_STATEMENT_SEPARATOR.split(" ", 1);
   const escaped = `'${text.replaceAll("\u0000", "").replaceAll("'", "''")}'`;
   // Parenthesized, so a cast after it applies to the whole text.
   return escaped.includes(DUCKDB_STATEMENT_SEPARATOR)
      ? `(${escaped.replaceAll(head, `-' || '-`)})`
      : escaped;
}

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
