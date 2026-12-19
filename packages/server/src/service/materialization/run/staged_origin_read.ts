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
 * `"Infinity"` or `"-Infinity"` and a negative zero as `"-0.0"`, which JSON
 * cannot hold and DuckDB reads as the same double. Each origin that registers a staged read is
 * characterized against its driver.
 *
 * Rows are written in batches as they arrive, each write awaited, so a large
 * extract is never held in memory. They come from the streamer the origin's
 * connection type registers ({@link ORIGIN_STREAMS}), else from its
 * connection's own `runSQLStream`; an origin with neither is refused, never
 * read through `runSQL`.
 */

import type { Connection, StreamingConnection } from "@malloydata/malloy";
import { randomUUID } from "crypto";
import * as fs from "fs";
import * as fsp from "fs/promises";
import * as os from "os";
import * as path from "path";
import { connectionTypeOf } from "../../connections/connection_type";
import type { QueryMetadata } from "../../connections/query_metadata";
import { quoteIdentifier, sqlString } from "../../core/quoting";
import { databricksRowStream } from "./databricks_build_session";
import { trinoRowStream } from "./trino_row_stream";

export { StagedOriginRefusedError } from "./staged_origin_refusal";

/** One column a staged read loads, and the DuckDB type it is stored as. */
export interface StagedColumn {
   readonly name: string;
   readonly type: string;
}

/** Whether every string in `value`, at any depth, is well-formed Unicode. */
function wellFormed(value: unknown): boolean {
   if (typeof value === "string") return value.isWellFormed();
   if (Array.isArray(value)) return value.every(wellFormed);
   if (value !== null && typeof value === "object") {
      return Object.values(value).every(wellFormed);
   }
   return true;
}

/**
 * A staged value holding text that is not well-formed Unicode (a lone
 * surrogate, as an NVARCHAR can): no copy can hold it, so no retry builds it.
 */
export class StagedValueNotUnicodeError extends Error {
   constructor(row: number, column: string) {
      super(
         `row ${row} of the origin's read holds text in ${column} that is not valid Unicode (a lone surrogate), which the copy cannot hold: fix the value at the origin, or leave ${column} out of the query`,
      );
   }
}

/** A value as its JSON form: exact text where JSON's own would lose it. */
function jsonValue(_key: string, value: unknown): unknown {
   if (typeof value === "bigint") return value.toString();
   // JSON writes -0 as 0; DuckDB reads "-0.0" as the negative zero.
   if (Object.is(value, -0)) return "-0.0";
   if (typeof value === "number" && !Number.isFinite(value)) {
      return Number.isNaN(value) ? "NaN" : value > 0 ? "Infinity" : "-Infinity";
   }
   return value;
}

/**
 * How many characters of staged lines are written to the file at once. Each
 * batch's write is awaited, which is the stage's backpressure: Bun's
 * `fs.WriteStream` can leave a write pending with no `drain`, so a stage
 * waiting on one never ends.
 */
const WRITE_BATCH_CHARS = 1024 ** 2;

/**
 * Write `rows`, `columns`' values only, to `file` as newline-delimited JSON,
 * in batches as they arrive. Returns how many it wrote. Only a value the row holds as
 * null or undefined is NULL: a row that lacks a column's key fails, since
 * the copy would hold a NULL the origin never had. Keys are read as the
 * row's own (a column named `__proto__`, `constructor` or `toString` is
 * never read from a prototype).
 */
export async function stageRows(
   rows: AsyncIterable<Record<string, unknown>>,
   columns: readonly StagedColumn[],
   file: string,
   signal?: AbortSignal,
   statfs: (dir: string) => Promise<fs.StatsFs> = fsp.statfs,
): Promise<number> {
   const out = await fsp.open(file, "wx");
   let batch = "";
   let n = 0;
   let unchecked = 0;
   try {
      for await (const row of rows) {
         if (signal?.aborted) throw new Error("the build was cancelled");
         const picked: Record<string, unknown> = Object.create(null);
         for (const c of columns) {
            if (!Object.hasOwn(row, c.name)) {
               throw new Error(
                  `row ${n + 1} of the origin's read has no value for ${c.name}`,
               );
            }
            picked[c.name] = row[c.name] ?? null;
            if (!wellFormed(picked[c.name])) {
               throw new StagedValueNotUnicodeError(n + 1, c.name);
            }
         }
         const line = `${JSON.stringify(picked, jsonValue)}\n`;
         unchecked += line.length;
         if (unchecked >= SPACE_CHECK_BYTES) {
            unchecked = 0;
            await assertStagingSpace(path.dirname(file), statfs);
         }
         batch += line;
         if (batch.length >= WRITE_BATCH_CHARS) {
            await out.writeFile(batch);
            batch = "";
         }
         n++;
      }
      // A stream cut short by the abort ends quietly, as if it were whole.
      if (signal?.aborted) throw new Error("the build was cancelled");
      await out.writeFile(batch);
   } catch (error) {
      // The stage's own failure is what the build reports, not the close's.
      await out.close().catch(() => undefined);
      throw error;
   }
   await out.close();
   return n;
}

/** The SELECT that reads staged `file` back, each column as its type. */
export function stagedSelect(
   file: string,
   columns: readonly StagedColumn[],
): string {
   const q = (name: string) => quoteIdentifier(name, "duckdb");
   const types = columns
      .map(
         (c) =>
            `${sqlString(c.name, "duckdb")}: ${sqlString(c.type, "duckdb")}`,
      )
      .join(", ");
   return `SELECT ${columns.map((c) => q(c.name)).join(", ")} FROM read_json(${sqlString(file, "duckdb")}, format = 'newline_delimited', columns = {${types}})`;
}

/** The origin a staged read runs on. */
export interface StagedOrigin {
   readonly connection: Connection;
}

/** How a staged read streams the rows of `sql` from an origin. */
export type OriginRowStream = {
   (
      connection: Connection,
      sql: string,
      signal?: AbortSignal,
      queryMetadata?: QueryMetadata,
   ): AsyncIterable<Record<string, unknown>>;
   /**
    * Whether the streamer's protocol makes every end explicit: it ends only
    * once the origin says the statement finished, and fails otherwise. Such
    * a read is not counted ({@link stageOriginRead}): the count's
    * unpartitioned window would send every row to one task, which on Trino,
    * with spill off by default, fails a large extract on its memory limit.
    */
   readonly endsExplicitly?: boolean;
};

/**
 * The row streamers of origin types whose Malloy connection does not stream
 * (`runSQLStream`), or does not give every value exactly, by connection
 * type. Each registers here with one entry. Trino's own stream truncates
 * every timestamp to the millisecond and reads a bigint past 2^53 as a
 * double (trino_row_stream.ts).
 */
export const ORIGIN_STREAMS: ReadonlyMap<string, OriginRowStream> = new Map([
   // Counted (no `endsExplicitly`): the driver's apache-arrow 13 reads a
   // payload cut at an IPC message boundary as a clean end, and the driver
   // checks no batch against its declared row count, so only the read's own
   // total catches a truncated transfer. The unpartitioned count runs on
   // one task, which a very large read pays for.
   ["databricks", databricksRowStream],
   // Trino's protocol ends a statement only by its last page (no `nextUri`)
   // or an `error`, and trino_session.ts fails a last page that is not
   // FINISHED.
   ["trino", Object.assign(trinoRowStream, { endsExplicitly: true })],
]);

/**
 * How `origin`'s rows are streamed: its type's registered streamer, else its
 * connection's own `runSQLStream`; undefined when it has neither. Never a
 * `runSQL`, which holds every row in memory and may hand a decimal over as
 * a double.
 */
function rowStream(
   origin: Connection,
   streams: ReadonlyMap<string, OriginRowStream>,
): OriginRowStream | undefined {
   const type = connectionTypeOf(origin);
   const registered = type === undefined ? undefined : streams.get(type);
   if (registered !== undefined) return registered;
   const c = origin as Partial<StreamingConnection>;
   if (typeof c.runSQLStream !== "function") return undefined;
   return (_connection, sql, signal, queryMetadata) =>
      (origin as StreamingConnection).runSQLStream(sql, {
         rowLimit: Number.MAX_SAFE_INTEGER,
         ...(signal ? { abortSignal: signal } : {}),
         ...(queryMetadata ? { queryMetadata } : {}),
      });
}

/** How many staged bytes are written between checks of the disk's free space. */
export const SPACE_CHECK_BYTES = 64 * 1024 ** 2;

/** The free space a stage leaves on its disk: 1 GiB, or 5% of the disk if more. */
const SPACE_FLOOR_BYTES = 1024 ** 3;
const SPACE_FLOOR_SHARE = 0.05;

/**
 * Throws when `dir`'s disk has less free space than the floor: a stage
 * that would fill the disk fails its build, rather than the server's other
 * writes.
 */
export async function assertStagingSpace(
   dir: string,
   statfs: (dir: string) => Promise<fs.StatsFs> = fsp.statfs,
): Promise<void> {
   const s = await statfs(dir);
   const free = Number(s.bavail) * Number(s.bsize);
   const floor = Math.max(
      SPACE_FLOOR_BYTES,
      Number(s.blocks) * Number(s.bsize) * SPACE_FLOOR_SHARE,
   );
   if (free < floor) {
      throw new Error(
         `staging the origin's rows would leave its disk under ${Math.round(floor / 1024 ** 2)} MiB free: the read stops here`,
      );
   }
}

/** A directory a build stages its reads in, and how it is removed. */
export interface StagingDirectory {
   readonly dir: string;
   remove(): Promise<void>;
}

/** A new staging directory, readable by this process alone. */
export async function stagingDirectory(): Promise<StagingDirectory> {
   // Named as a build session's working directory (`malloy-build-<pid>-`),
   // beside them, so the startup sweep of an earlier process's directories
   // (materialization_build_session.ts `removeStaleBuildDirs`) removes a
   // stage a killed build left behind.
   const dir = await fsp.mkdtemp(
      path.join(os.tmpdir(), `malloy-build-${process.pid}-stage-`),
   );
   return {
      dir,
      remove: () => fsp.rm(dir, { recursive: true, force: true }),
   };
}

/** The column the staged read adds: the read's own row count, on every row. */
export const TOTAL_COLUMN = "__publisher_total";

/**
 * How an origin's SQL nests a query: the `FROM (…) AS <alias>` clause and
 * the `WITH …, ` its outer SELECT begins with (the shape of
 * materialization/subselect.ts `SqlSubselect`, whose registry the build
 * passes in).
 */
export type Subselect = (
   sql: string,
   alias: string,
) => { with: string; from: string };

/** A subselect most SQL dialects read: the select on lines of its own. */
const plainSubselect: Subselect = (sql, alias) => ({
   with: "",
   from: `FROM (\n${sql.replace(/[\s;]+$/, "")}\n) AS ${alias}`,
});

/**
 * Run `sql` on `origin` and stage its `columns` in a new file in `dir`:
 * the SELECT that reads them back in the destination, and the row count.
 *
 * The read carries its own row count, `COUNT(*) OVER ()` around `sql`
 * (nested by the origin's `subselect`), in the same statement: a stream
 * that ends early ends as if it were whole, so its rows are checked
 * against the total on its first row ({@link StagedReadShortError}). One
 * statement, so no write between two reads and no second run of the
 * query.
 */
export async function stageOriginRead(
   origin: StagedOrigin,
   sql: string,
   columns: readonly StagedColumn[],
   dir: string,
   options: {
      signal?: AbortSignal;
      /** The query metadata the read carries. */
      queryMetadata?: QueryMetadata;
      /** How the origin nests a query; a plain subselect by default. */
      subselect?: Subselect;
      /** Test seam: the registered streamers ({@link ORIGIN_STREAMS}). */
      streams?: ReadonlyMap<string, OriginRowStream>;
   } = {},
): Promise<{ select: string; rows: number }> {
   const { signal } = options;
   const stream = rowStream(
      origin.connection,
      options.streams ?? ORIGIN_STREAMS,
   );
   if (stream === undefined) {
      throw new Error(
         `${origin.connection.name} cannot stream a query's rows, which an extract's staged read needs: its connection type registers no row streamer`,
      );
   }
   const nested = (options.subselect ?? plainSubselect)(
      sql,
      "__publisher_read",
   );
   // A streamer whose protocol makes its end explicit reads the SQL as it
   // is; any other carries its own total, to catch a stream cut short.
   const counted = stream.endsExplicitly
      ? sql
      : `${nested.with}SELECT __publisher_read.*, COUNT(*) OVER () AS ${TOTAL_COLUMN} ${nested.from}`;
   let total: unknown;
   async function* withTotal(
      rows: AsyncIterable<Record<string, unknown>>,
   ): AsyncIterable<Record<string, unknown>> {
      for await (const row of rows) {
         if (total === undefined) {
            total = Object.hasOwn(row, TOTAL_COLUMN) ? row[TOTAL_COLUMN] : null;
         }
         yield row;
      }
   }
   const file = path.join(dir, `${randomUUID()}.ndjson`);
   const rows = await stageRows(
      withTotal(
         stream(origin.connection, counted, signal, options.queryMetadata),
      ),
      columns,
      file,
      signal,
   );
   // An empty read has no row to carry its total, and nothing to miss.
   if (!stream.endsExplicitly && rows > 0 && Number(total) !== rows) {
      throw new StagedReadShortError(origin.connection.name, rows, total);
   }
   return { select: stagedSelect(file, columns), rows };
}

/**
 * A staged read whose stream ended before its rows did: it carried fewer
 * rows than the total its own statement counted. Never retryable on its
 * own: the stream, not the data, is at fault.
 */
export class StagedReadShortError extends Error {
   constructor(connection: string, streamed: number, total: unknown) {
      super(
         `${connection} streamed ${streamed} rows of a read whose own total is ${total === null || total === undefined ? "missing" : String(total)}: the stream ended early, so nothing is written`,
      );
   }
}
