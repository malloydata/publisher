// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's build read from a DuckDB origin: in process, exactly.
 *
 * The origin is a DuckDB instance of this server (the package's sandbox, or
 * an environment `duckdb` connection, each under its own lockdown), and the
 * destination is a build session, another instance. The extract query runs
 * on the origin, its rows streamed as DuckDB's JSON-safe values: a `DECIMAL`,
 * a `BIGINT` and a `HUGEINT` as their exact text, a timestamp as its text to
 * the nanosecond, a `DOUBLE` as the shortest text that reads back the same
 * double, lists and structs as JSON. They are staged as newline-delimited
 * JSON in a file the build owns, and the destination reads that file with
 * every column's described type, so each value is cast once, from exact
 * text, into the type that holds it.
 *
 * The table is created with the described types and no `COLLATE`: DuckLake
 * storage, where extracts land, refuses collations, so the copy compares
 * every text column exactly.
 */

import type { Connection } from "@malloydata/malloy";
import * as fs from "fs";
import { assertDuckdbOneSelect } from "./duckdb_describe";
import type { ExtractDescribedColumn } from "./extract_types";

/** A DuckDB identifier, always quoted. */
function ident(name: string): string {
   return `"${name.replace(/"/g, '""')}"`;
}

/** A DuckDB string literal. */
function literal(s: string): string {
   return `'${s.replace(/'/g, "''")}'`;
}

/** The mapped columns of a describe, refusing a refused one. */
function mapped(
   columns: readonly ExtractDescribedColumn[],
): { name: string; type: string }[] {
   return columns.map((c) => {
      if (c.duckdbType === undefined) {
         throw new Error(
            `column ${c.name} has no DuckDB type: the extract is refused`,
         );
      }
      return { name: c.name, type: c.duckdbType };
   });
}

/**
 * Runs `sql` on DuckDB connection `origin` and writes its rows, the mapped
 * `columns` only, to `file` as newline-delimited JSON. Returns the count.
 */
export async function stageDuckdbExtract(
   origin: Connection,
   sql: string,
   columns: readonly ExtractDescribedColumn[],
   file: string,
   signal?: AbortSignal,
): Promise<number> {
   const names = mapped(columns).map((c) => c.name);
   // The query runs here, so it is checked as one SELECT first, as the
   // describe checks it.
   await assertDuckdbOneSelect(origin.name, sql);
   const stream = (
      origin as unknown as {
         runSQLStream(
            sql: string,
            options: { rowLimit?: number; abortSignal?: AbortSignal },
         ): AsyncIterable<Record<string, unknown>>;
      }
   ).runSQLStream(sql, {
      rowLimit: Number.MAX_SAFE_INTEGER,
      ...(signal ? { abortSignal: signal } : {}),
   });
   const out = fs.createWriteStream(file, { encoding: "utf8" });
   let n = 0;
   try {
      for await (const row of stream) {
         const picked: Record<string, unknown> = {};
         for (const name of names) picked[name] = row[name] ?? null;
         if (!out.write(`${JSON.stringify(picked)}\n`)) {
            await new Promise<void>((r) => out.once("drain", () => r()));
         }
         n++;
      }
   } finally {
      await new Promise<void>((resolve, reject) =>
         out.end((err?: Error | null) => (err ? reject(err) : resolve())),
      );
   }
   if (signal?.aborted) throw new Error("the build was cancelled");
   return n;
}

/**
 * The statements that create `table` in the destination with the described
 * columns and load the rows staged in `file`.
 */
export function loadStagedExtractSQL(
   table: string,
   columns: readonly ExtractDescribedColumn[],
   file: string,
): string[] {
   const cols = mapped(columns);
   const ddl = cols.map((c) => `${ident(c.name)} ${c.type}`).join(", ");
   const read = cols
      .map((c) => `${literal(c.name)}: ${literal(c.type)}`)
      .join(", ");
   return [
      `CREATE TABLE ${table} (${ddl})`,
      `INSERT INTO ${table} SELECT ${cols.map((c) => ident(c.name)).join(", ")} FROM read_json(${literal(file)}, format = 'newline_delimited', columns = {${read}})`,
   ];
}
