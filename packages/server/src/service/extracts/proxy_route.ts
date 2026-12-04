// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the describe route (`POST …/connections/{connection}/extractDescribe`)
 * does to a request and its answer on this server, the remote a `publisher`
 * proxy asks:
 *
 * - **A DuckDB-family origin is refused.** DuckDB reads a file at bind to
 *   learn its columns, so a describe can return what a file holds, and the
 *   environment's DuckDB instance keeps the paths its setup reads allowed:
 *   it is locked after its setup, so the route cannot turn that off for one
 *   describe. The route never needs a file, so it describes no DuckDB, DuckLake
 *   or MotherDuck connection ({@link duckdbOriginRefusal}).
 * - **Only the tables the SQL reads are read in the catalog.** A projection
 *   or an operand the caller names is kept only when the parse of the SQL
 *   reads its table ({@link shapesReadBy}): on Postgres, DuckDB's parse
 *   (Postgres's grammar); on BigQuery, the dry run's own referenced tables,
 *   which the BigQuery describe checks each projection's table against.
 * - **A database's error is relayed as a fixed message.** An unreachable
 *   origin's finding says only that the origin refused the SQL or could not
 *   be reached, or did not answer in time ({@link relayedForProxy}); the
 *   driver's text is logged here, never relayed.
 */

import type { Connection } from "@malloydata/malloy";
import { logger } from "../../logger";
import type {
   ExtractColumnRef,
   ExtractDescribeColumn,
} from "../governance/ir/extract_query_shape";
import { hasUrlScheme } from "../duckdb_lockdown";
import { duckdbFileReadIn, tablesReadIn } from "./duckdb_describe";
import { foldedTablePathParts } from "../quoting";
import type { ExtractDescription } from "./extract_types";

/** A dotted SQL name at the start of a text: plain or quoted identifiers. */
const PG_NAME_PREFIX =
   /^\s*(?:"(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_$]*)(?:\s*\.\s*(?:"(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_$]*))*/;

/** A `.table()` path's parts as Postgres folds them, read strictly. */
function pgTableParts(path: string): string[] | undefined {
   return foldedTablePathParts(path, "postgres", { strict: true });
}

/** The folded parts of the dotted name `text` starts with (the rest ignored). */
function pgNameAt(text: string): string[] | undefined {
   const name = PG_NAME_PREFIX.exec(text);
   return name ? pgTableParts(name[0]) : undefined;
}

/**
 * Each table Postgres SQL reads, by its parts as Postgres folds them (a
 * plain identifier lower-cased, a quoted one as written): DuckDB's parse
 * finds the table and where its name starts, and the name is read there in
 * the SQL's own text, which says which parts are quoted. Throws when a name
 * cannot be read back as the parse holds it.
 */
async function pgTablesReadIn(sql: string): Promise<string[][]> {
   const bytes = Buffer.from(sql, "utf8");
   return (await tablesReadIn(sql)).map((ref) => {
      const folded =
         ref.location !== undefined
            ? pgNameAt(bytes.subarray(ref.location).toString("utf8"))
            : undefined;
      if (
         folded === undefined ||
         folded.length !== ref.parts.length ||
         folded.some((f, i) => f.toLowerCase() !== ref.parts[i].toLowerCase())
      ) {
         throw new Error("a table name the parse could not place");
      }
      return folded;
   });
}

/**
 * Whether a table reference may be read, for SQL on a `dialect` origin: on
 * Postgres when the parse of the SQL reads that table, both compared as
 * Postgres folds them, and the reference's path is plain or quoted
 * identifiers only; on BigQuery always (its describe reads a projection's
 * table only when the dry run lists it); on any other dialect, never. A SQL
 * that does not parse reads none.
 */
async function tableReadTest(
   sql: string,
   dialect: string,
): Promise<(tablePath: string) => boolean> {
   if (dialect === "standardsql") return () => true;
   if (dialect !== "postgres") return () => false;
   let read: string[][];
   try {
      read = await pgTablesReadIn(sql);
   } catch {
      return () => false;
   }
   const keys = new Set(read.map((parts) => JSON.stringify(parts)));
   return (tablePath) => {
      const parts = pgTableParts(tablePath);
      return parts !== undefined && keys.has(JSON.stringify(parts));
   };
}

/** `columns` with every table reference the SQL's parse does not read dropped. */
export async function shapesReadBy(
   sql: string,
   dialect: string,
   columns: readonly ExtractDescribeColumn[],
): Promise<ExtractDescribeColumn[]> {
   const reads = await tableReadTest(sql, dialect);
   const read = (ref: ExtractColumnRef | undefined) =>
      ref !== undefined && ref.kind === "table" && reads(ref.tablePath);
   return columns.map((c) => {
      const projection = read(c.projection) ? c.projection : undefined;
      const operand = read(c.aggregate?.operand)
         ? c.aggregate?.operand
         : undefined;
      return {
         name: c.name,
         ...(c.code !== undefined ? { code: c.code } : {}),
         ...(projection ? { projection } : {}),
         ...(c.aggregate
            ? {
                 aggregate: {
                    fn: c.aggregate.fn,
                    ...(operand ? { operand } : {}),
                 },
              }
            : {}),
      };
   });
}

/** How the route's refusal names a DuckDB-family connection type. */
const DUCKDB_FAMILY: Readonly<Record<string, string>> = {
   duckdb: "DuckDB",
   ducklake: "DuckLake",
   motherduck: "MotherDuck",
};

/**
 * `path` for a message: a URL without its query or fragment, its userinfo
 * shown as `<userinfo>` (so `abfss://<userinfo>@account/…` still says which
 * URL it was, and never shows a credential).
 */
export function shownPath(path: string): string {
   if (!hasUrlScheme(path)) return path;
   try {
      const u = new URL(path);
      const userinfo = u.username !== "" || u.password !== "";
      u.username = "";
      u.password = "";
      u.search = "";
      u.hash = "";
      return userinfo
         ? `${u.protocol}//<userinfo>@${u.host}${u.pathname}`
         : u.toString();
   } catch {
      return path
         .replace(/[?#].*$/, "")
         .replace(/\/\/[^/@]*@/, "//<userinfo>@");
   }
}

/**
 * Why the route refuses `connection` as an origin, or undefined when it is
 * not of the DuckDB family (DuckDB, DuckLake and MotherDuck all speak the
 * `duckdb` dialect). The reason names the first file its SQL reads when
 * the parse finds one, and otherwise the connection's `connectionType`.
 */
export async function duckdbOriginRefusal(
   connection: Connection,
   connectionName: string,
   connectionType: string | undefined,
   sql: string,
): Promise<string | undefined> {
   if (connection.dialectName !== "duckdb") return undefined;
   let file: string | undefined;
   try {
      file = await duckdbFileReadIn(sql);
   } catch {
      file = undefined;
   }
   return file !== undefined
      ? `${shownPath(file)} reads a file: an extract's origin is never a file read through a publisher proxy`
      : `'${connectionName}' is a ${DUCKDB_FAMILY[connectionType ?? ""] ?? "DuckDB"} connection, which can read files when it describes a query: an extract's origin through a publisher proxy is never a DuckDB, DuckLake or MotherDuck connection`;
}

/** The fixed message an unreachable origin's finding is relayed with. */
export const ORIGIN_REFUSED_MESSAGE =
   "the origin refused the extract query's describe or could not be reached; the remote's log has the detail";
/** The fixed message a describe that ran out of time is relayed with. */
export const ORIGIN_TIMEOUT_MESSAGE =
   "the origin did not answer within the describe's timeout";

/**
 * `d` with each unreachable origin's message replaced by a fixed one for its
 * class, the database's own text logged here.
 */
export function relayedForProxy(
   connectionName: string,
   d: ExtractDescription,
): ExtractDescription {
   return {
      ...d,
      findings: d.findings.map((f) => {
         if (f.code !== "extract-origin-unreachable") return f;
         logger.warn("extract describe for a publisher proxy failed", {
            connection: connectionName,
            error: f.message,
         });
         return {
            ...f,
            message:
               /did not answer within the describe's (\d+ ms )?timeout/.test(
                  f.message,
               )
                  ? ORIGIN_TIMEOUT_MESSAGE
                  : ORIGIN_REFUSED_MESSAGE,
         };
      }),
   };
}
