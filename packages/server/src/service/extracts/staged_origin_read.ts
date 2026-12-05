// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's read from an origin DuckDB cannot query itself (no
 * passthrough): the origin runs the read's SQL through its Malloy
 * connection, its rows are streamed to a newline-delimited JSON file the
 * build owns, and the destination session reads that file back with every
 * column's described DuckDB type, so each value is cast once, from the text
 * the driver gave, into the type that holds it.
 *
 * Exactness rests on the driver handing over values whose JSON form DuckDB
 * reads back exactly into the described type: a decimal or an integer past
 * 2^53 as its text, a timestamp as its text, a double as a JS number (whose
 * JSON is the shortest text that reads back the same double). A JS
 * `bigint` is written as its text, and a non-finite number as `"NaN"`,
 * `"Infinity"` or `"-Infinity"`, which JSON cannot hold and DuckDB reads as
 * the same double. Each origin that registers a staged read is
 * characterized against its driver.
 *
 * Rows are written as they arrive, with the file's backpressure, so a large
 * extract is never held in memory.
 */

import type { Connection, StreamingConnection } from "@malloydata/malloy";
import { randomUUID } from "crypto";
import * as fs from "fs";
import * as fsp from "fs/promises";
import * as os from "os";
import * as path from "path";
import { quoteIdentifier, sqlStringLiteral } from "../quoting";

/** One column a staged read loads, and the DuckDB type it is stored as. */
export interface StagedColumn {
   readonly name: string;
   readonly type: string;
}

/** A value as its JSON form: exact text where JSON's own would lose it. */
function jsonValue(_key: string, value: unknown): unknown {
   if (typeof value === "bigint") return value.toString();
   if (typeof value === "number" && !Number.isFinite(value)) {
      return Number.isNaN(value) ? "NaN" : value > 0 ? "Infinity" : "-Infinity";
   }
   return value;
}

/**
 * Write `rows`, `columns`' values only (a missing one as NULL), to `file` as
 * newline-delimited JSON, as they arrive. Returns how many it wrote.
 */
export async function stageRows(
   rows: AsyncIterable<Record<string, unknown>>,
   columns: readonly StagedColumn[],
   file: string,
   signal?: AbortSignal,
): Promise<number> {
   const out = fs.createWriteStream(file, { encoding: "utf8", flags: "wx" });
   const failed = new Promise<never>((_, reject) => out.once("error", reject));
   failed.catch(() => undefined);
   let n = 0;
   try {
      for await (const row of rows) {
         if (signal?.aborted) throw new Error("the build was cancelled");
         const picked: Record<string, unknown> = {};
         for (const c of columns) picked[c.name] = row[c.name] ?? null;
         if (!out.write(`${JSON.stringify(picked, jsonValue)}\n`)) {
            await Promise.race([
               new Promise<void>((r) => out.once("drain", () => r())),
               failed,
            ]);
         }
         n++;
      }
   } finally {
      await Promise.race([
         new Promise<void>((resolve, reject) =>
            out.end((err?: Error | null) => (err ? reject(err) : resolve())),
         ),
         failed,
      ]);
   }
   return n;
}

/** The SELECT that reads staged `file` back, each column as its type. */
export function stagedSelect(
   file: string,
   columns: readonly StagedColumn[],
): string {
   const q = (name: string) => quoteIdentifier(name, "duckdb");
   const types = columns
      .map((c) => `${sqlStringLiteral(c.name)}: ${sqlStringLiteral(c.type)}`)
      .join(", ");
   return `SELECT ${columns.map((c) => q(c.name)).join(", ")} FROM read_json(${sqlStringLiteral(file)}, format = 'newline_delimited', columns = {${types}})`;
}

function isStreaming(c: Connection): c is StreamingConnection {
   return (
      typeof (c as Partial<StreamingConnection>).runSQLStream === "function"
   );
}

/** A directory a build stages its reads in, and how it is removed. */
export interface StagingDirectory {
   readonly dir: string;
   remove(): Promise<void>;
}

/** A new staging directory, readable by this process alone. */
export async function stagingDirectory(): Promise<StagingDirectory> {
   const dir = await fsp.mkdtemp(
      path.join(os.tmpdir(), "publisher-extract-stage-"),
   );
   return {
      dir,
      remove: () => fsp.rm(dir, { recursive: true, force: true }),
   };
}

/**
 * Run `sql` on `origin` and stage its `columns` in a new file in `dir`:
 * the SELECT that reads them back in the destination, and the row count.
 */
export async function stageOriginRead(
   origin: Connection,
   sql: string,
   columns: readonly StagedColumn[],
   dir: string,
   signal?: AbortSignal,
): Promise<{ select: string; rows: number }> {
   if (!isStreaming(origin)) {
      throw new Error(
         `${origin.name} cannot stream a query's rows, which an extract's staged read needs`,
      );
   }
   const file = path.join(dir, `${randomUUID()}.ndjson`);
   const rows = await stageRows(
      origin.runSQLStream(sql, {
         rowLimit: Number.MAX_SAFE_INTEGER,
         ...(signal ? { abortSignal: signal } : {}),
      }),
      columns,
      file,
      signal,
   );
   return { select: stagedSelect(file, columns), rows };
}
