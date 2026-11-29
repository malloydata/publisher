// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckLake table's stats, read from its catalog's metadata tables and
 * never from its data files: the stats route's DuckLake answer
 * (`table_metadata_read.ts`). Nothing here scans the table, so the answer
 * takes no query slot and writes no access record.
 *
 * The row count is the table's live rows, exact where the catalog accounts
 * for every delete:
 *
 *    Σ record_count of the live data files (`ducklake_data_file`)
 *  − Σ delete_count of the live delete files of those files (`ducklake_delete_file`)
 *  + the live inlined rows (`ducklake_inlined_data_<table>_<version>`, each named
 *    in `ducklake_inlined_data_tables`, with no end snapshot)
 *  − the inlined deletes of rows of those files (`ducklake_inlined_delete_<table>`)
 *
 * `ducklake_table_stats.record_count` is not used for it: it counts the rows
 * written, not the rows live. No delete lowers it (a delete file, an inlined
 * delete, a deleted inlined row), and only a rewrite of the table's files
 * brings it back to the live count. A live delete file holds every delete of
 * its data file (a later delete writes a new file of them all), and an
 * inlined delete is of a row no delete file holds, so the terms do not
 * overlap. The inlined terms count rows the catalog itself holds (inlining's
 * bounded batches), never a value. A catalog that records no inlined delete
 * of the table has no such table, which reads as none.
 *
 * Where the catalog leaves deletes unaccounted (a delete file with no
 * `delete_count`, an inlined-delete table that exists and does not read),
 * the count is an estimate: `rowCount` counts those deletes as nothing and
 * `rowCountBand` spans what they could remove. Where it cannot give the rows
 * at all (a data file with no `record_count`, a metadata read that fails, a
 * table the catalog does not list) the answer is unsupported, never a count
 * of the table.
 *
 * Bytes are the live data and delete files' sizes (what `ducklake_table_info`
 * sums); inlined rows have no file. The last modification is the time of the
 * latest snapshot whose changes inserted into or deleted from the table, or
 * of its creation, as `ducklake_snapshot_changes` records them; a compaction
 * or a flush of inlined rows moves rows without changing them.
 *
 * Written against catalog format 1.0, the one the pinned engine's `ducklake`
 * extension writes (DuckDB 1.5.5, extension d8a1881e) and the range
 * `ducklake_version.ts` admits, and checked against 1.1, which only renames
 * an inlined row's snapshot columns (`end_snapshot` to
 * `_ducklake_end_snapshot`): the catalog's recorded format picks the name.
 */

import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import { metadataCatalogRef } from "../../dialects/ducklake_catalog";
import { escapeSQL } from "../../duckdb_session_setup";
import { quoteIdentifier } from "../../quoting";
import {
   catalogInstant,
   catalogNumber,
   duckdbNameMatch,
   type StatsNumbers,
} from "./warehouse_sql";

/** Runs one of Publisher's own catalog statements on the table's connection. */
export type CatalogRows = (sql: string) => Promise<Record<string, unknown>[]>;

/** A DuckLake answer: the numbers, or why the catalog cannot give them. */
export type DuckLakeStats = StatsNumbers | { unsupported: string };

/** The table `parts` names, in a DuckLake catalog the connection attached. */
interface LakeTable {
   catalog: string;
   schema: string;
   table: string;
}

/**
 * Where the table `parts` names lives, when it is in a DuckLake catalog the
 * session attached (as DuckDB resolves the name), from DuckDB's own catalog.
 */
export function lakeTableSql(parts: readonly string[]): string {
   return (
      "SELECT database_name, schema_name, table_name FROM duckdb_tables() " +
      `WHERE NOT internal AND ${duckdbNameMatch([...parts], "table_name")} ` +
      "AND database_name IN (SELECT database_name FROM duckdb_databases() WHERE type = 'ducklake')"
   );
}

/** The change kinds of `ducklake_snapshot_changes` that change a table's rows. */
const ROW_CHANGES =
   "inserted_into_table|deleted_from_table|inlined_insert|inlined_delete";

/**
 * One row of what the metadata tables `meta` record of `lake`'s live files:
 * its table id, the files' rows, the deletes of them, the files' bytes, and
 * its last row change's time.
 */
export function lakeFilesSql(meta: string, lake: LakeTable): string {
   const lit = (v: string) => `'${escapeSQL(v)}'`;
   return (
      "WITH tbl AS (" +
      `SELECT t.table_id FROM ${meta}.ducklake_table t JOIN ${meta}.ducklake_schema s ON s.schema_id = t.schema_id ` +
      `WHERE s.schema_name = ${lit(lake.schema)} AND t.table_name = ${lit(lake.table)} ` +
      "AND s.end_snapshot IS NULL AND t.end_snapshot IS NULL), " +
      "live AS (" +
      `SELECT data_file_id, record_count, file_size_bytes FROM ${meta}.ducklake_data_file ` +
      "WHERE table_id = (SELECT table_id FROM tbl) AND end_snapshot IS NULL), " +
      "dels AS (" +
      `SELECT d.delete_count, d.file_size_bytes, l.record_count AS file_rows FROM ${meta}.ducklake_delete_file d ` +
      "JOIN live l ON l.data_file_id = d.data_file_id WHERE d.end_snapshot IS NULL) " +
      "SELECT (SELECT table_id FROM tbl) AS table_id, " +
      "(SELECT count(*) FROM live WHERE record_count IS NULL) AS uncounted_files, " +
      "(SELECT coalesce(sum(record_count), 0) FROM live) AS file_rows, " +
      "(SELECT coalesce(sum(delete_count), 0) FROM dels) AS deleted, " +
      "(SELECT coalesce(sum(file_rows), 0) FROM dels WHERE delete_count IS NULL) AS unknown_deletes_bound, " +
      "(SELECT coalesce(sum(file_size_bytes), 0) FROM live) + (SELECT coalesce(sum(file_size_bytes), 0) FROM dels) AS bytes, " +
      `(SELECT value FROM ${meta}.ducklake_metadata WHERE key = 'version' AND scope IS NULL) AS format, ` +
      `(SELECT max(snapshot_time) FROM ${meta}.ducklake_snapshot WHERE snapshot_id = (` +
      "SELECT max(id) FROM (" +
      `SELECT snapshot_id AS id FROM ${meta}.ducklake_snapshot_changes ` +
      `WHERE regexp_matches(changes_made, '(^|,)(${ROW_CHANGES}):' || CAST((SELECT table_id FROM tbl) AS VARCHAR) || '(,|$)') ` +
      `UNION ALL SELECT min(begin_snapshot) FROM ${meta}.ducklake_table WHERE table_id = (SELECT table_id FROM tbl)` +
      "))) AS last_modified"
   );
}

/** The inlined-data tables `meta` names for table `tableId`. */
export function inlinedTablesSql(meta: string, tableId: number): string {
   return `SELECT table_name FROM ${meta}.ducklake_inlined_data_tables WHERE table_id = ${tableId}`;
}

/**
 * The column an inlined row's end snapshot is in, by the catalog's format:
 * 1.1 prefixed it (`_ducklake_end_snapshot`) so it cannot meet a column of
 * the table's own.
 */
export function inlinedEndColumn(format: unknown): string {
   const [major, minor] = String(format ?? "")
      .split(".")
      .map(Number);
   return major > 1 || (major === 1 && minor >= 1)
      ? "_ducklake_end_snapshot"
      : "end_snapshot";
}

/** The live rows of the inlined-data tables `tables`, one sum. */
export function inlinedRowsSql(
   meta: string,
   tables: readonly string[],
   endColumn: string,
): string {
   return (
      "SELECT coalesce(sum(n), 0) AS n FROM (" +
      tables
         .map(
            (t) =>
               `SELECT count(*) AS n FROM ${meta}.${quoteIdentifier(t, "duckdb")} WHERE ${quoteIdentifier(endColumn, "duckdb")} IS NULL`,
         )
         .join(" UNION ALL ") +
      ")"
   );
}

/** The inlined deletes of rows of table `tableId`'s live data files. */
export function inlinedDeletesSql(meta: string, tableId: number): string {
   return (
      `SELECT count(*) AS n FROM ${meta}.${quoteIdentifier(`ducklake_inlined_delete_${tableId}`, "duckdb")} ` +
      `WHERE file_id IN (SELECT data_file_id FROM ${meta}.ducklake_data_file WHERE table_id = ${tableId} AND end_snapshot IS NULL)`
   );
}

/** Whether `error` is a catalog's "no such table". */
function noSuchTable(error: unknown): boolean {
   return /does not exist/i.test(
      error instanceof Error ? error.message : String(error),
   );
}

/** A number the catalog's read gave, 0 when it gave none. */
function count(row: Record<string, unknown> | undefined, key: string): number {
   return catalogNumber(row?.[key]) ?? 0;
}

/**
 * The stats of the table `parts` names from its DuckLake catalog's metadata
 * (in `metadataSchema` when the connection configures one), or undefined
 * when the table is not in a DuckLake catalog the session attached.
 */
export async function readDuckLakeTableStats(
   rows: CatalogRows,
   parts: readonly string[],
   metadataSchema: string | undefined,
): Promise<DuckLakeStats | undefined> {
   const [located, ...more] = await rows(lakeTableSql(parts));
   if (!located) return undefined;
   if (more.length > 0) {
      return { unsupported: "The table name matches more than one table" };
   }
   const lake: LakeTable = {
      catalog: String(located.database_name),
      schema: String(located.schema_name),
      table: String(located.table_name),
   };
   const meta = metadataCatalogRef(lake.catalog, metadataSchema);
   const unread = (what: string, error: unknown) => {
      logger.warn("DuckLake catalog stats did not read", {
         read: what,
         code: errorCodeOf(error),
      });
      return { unsupported: "The DuckLake catalog's metadata did not read" };
   };
   let files: Record<string, unknown> | undefined;
   try {
      [files] = await rows(lakeFilesSql(meta, lake));
   } catch (error) {
      return unread("files", error);
   }
   const tableId = catalogNumber(files?.table_id);
   if (tableId === null || !Number.isSafeInteger(tableId)) {
      return { unsupported: "The DuckLake catalog does not list this table" };
   }
   if (count(files, "uncounted_files") > 0) {
      return {
         unsupported:
            "The DuckLake catalog does not record the row count of every data file",
      };
   }
   let inlined = 0;
   try {
      const tables = (await rows(inlinedTablesSql(meta, tableId))).map((r) =>
         String(r.table_name),
      );
      if (tables.length > 0) {
         inlined = count(
            (
               await rows(
                  inlinedRowsSql(meta, tables, inlinedEndColumn(files?.format)),
               )
            )[0],
            "n",
         );
      }
   } catch (error) {
      return unread("inlined rows", error);
   }
   const fileRows = count(files, "file_rows");
   const deleted = count(files, "deleted");
   let inlinedDeletes = 0;
   // What the deletes left unaccounted could remove.
   let unaccounted = count(files, "unknown_deletes_bound");
   try {
      inlinedDeletes = count(
         (await rows(inlinedDeletesSql(meta, tableId)))[0],
         "n",
      );
   } catch (error) {
      if (!noSuchTable(error)) {
         logger.warn("DuckLake inlined deletes did not read", {
            code: errorCodeOf(error),
         });
         unaccounted = fileRows - deleted;
      }
   }
   const rowCount = Math.max(0, fileRows - deleted + inlined - inlinedDeletes);
   return {
      rowCount,
      ...(unaccounted > 0
         ? {
              rowCountBand: {
                 low: Math.max(0, rowCount - unaccounted),
                 high: rowCount,
              },
           }
         : {}),
      bytes: catalogNumber(files?.bytes),
      lastModified: catalogInstant(files?.last_modified),
   };
}
