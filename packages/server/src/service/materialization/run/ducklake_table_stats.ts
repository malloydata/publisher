// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckLake table's stats, read from its catalog's metadata tables and
 * never from its data files: the stats route's DuckLake answer
 * (`table_metadata_read.ts`). Nothing here scans the table, so the answer
 * writes no access record. It still holds a query slot, as every stats read
 * does: it loads the metadata database every reader and writer of the lake
 * shares.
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
 * sums); inlined rows have no file. The last modification is the latest
 * snapshot that wrote or retired any of the table's storage, or created it:
 * the begin and end snapshots of its data files, delete files and inlined
 * rows, the begin snapshots of its inlined deletes, and the snapshot that
 * wrote its newest file (by file id: DuckLake draws data and delete file ids
 * from one counter that each snapshot records as `next_file_id`, and a delete
 * that rewrites a data file's delete file keeps the first delete's
 * `begin_snapshot` but takes a new id). So every row change moves it, and so
 * does a rewrite of the table's storage that changes no row: a compaction,
 * and a flush of inlined rows into files.
 *
 * Snapshot expiry (`ducklake_expire_snapshots`) deletes snapshots, and a
 * term whose snapshot is gone is dropped, never replaced by a later one: the
 * answer is the latest term that survives, so it may be earlier than the
 * true last write, or null when none survives. The newest file's writer is
 * taken only when the snapshot just before it (snapshot ids are consecutive)
 * survives and had not yet passed the file's id; otherwise the first later
 * survivor would be some other commit, perhaps another table's.
 *
 * Every read names the table by its id as a constant, so a Postgres catalog
 * gets it as a filter. On a Postgres catalog each statement runs in Postgres
 * whole (`postgres_query` on the metadata catalog DuckLake attached), since
 * DuckDB's scan pushes a comparison to Postgres but not `IS NULL`, nor a
 * subquery's value: only the aggregates cross. Nothing reads
 * `ducklake_snapshot_changes`, which holds every change of every table.
 *
 * Written against catalog format 1.0, the one the pinned engine's `ducklake`
 * extension writes (DuckDB 1.5.5, extension d8a1881e) and the range
 * `ducklake_version.ts` admits, and checked against 1.1, which only renames
 * an inlined row's snapshot columns (`begin_snapshot`, `end_snapshot` to
 * `_ducklake_begin_snapshot`, `_ducklake_end_snapshot`): the catalog's
 * recorded format picks the names.
 */

import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import {
   METADATA_CATALOG_PREFIX,
   metadataCatalogRef,
} from "../../dialects/ducklake_catalog";
import { escapeSQL } from "../../duckdb_session_setup";
import { DUCKLAKE } from "../../dialects/ducklake";
import { POSTGRES } from "../../dialects/postgres";
import { quoteIdentifier } from "../../quoting";
import {
   catalogInstant,
   catalogNumber,
   duckdbNameMatch,
   type StatsNumbers,
} from "./warehouse_sql";

/** Runs one of Publisher's own catalog statements on the table's connection. */
type CatalogRows = (sql: string) => Promise<Record<string, unknown>[]>;

/** A DuckLake answer: the numbers, or why the catalog cannot give them. */
type DuckLakeStats = StatsNumbers | { unsupported: string };

/**
 * Where the table `parts` names lives, when it is in a DuckLake catalog the
 * session attached (as DuckDB resolves the name), from DuckDB's own catalog.
 * DuckDB types an attached DuckLake catalog by the connection type's name.
 */
function lakeTableSql(parts: readonly string[]): string {
   return (
      "SELECT database_name, schema_name, table_name FROM duckdb_tables() " +
      `WHERE NOT internal AND ${duckdbNameMatch([...parts], "table_name")} ` +
      `AND database_name IN (SELECT database_name FROM duckdb_databases() WHERE type = '${DUCKLAKE.type}')`
   );
}

/** The kind of database DuckLake catalog `catalog` keeps its metadata in. */
function catalogTypeSql(catalog: string): string {
   return `SELECT catalog_type FROM ducklake_settings('${escapeSQL(catalog)}')`;
}

/**
 * How statements reach one catalog's metadata tables: `ref` names a table,
 * `run` runs a statement written in the SQL both engines read. On a
 * Postgres catalog it runs in Postgres whole; on any other, in DuckDB over
 * the attached metadata catalog.
 */
interface MetadataReader {
   ref(table: string): string;
   /** A string literal the engine the statement runs in reads. */
   lit(value: string): string;
   run(sql: string): Promise<Record<string, unknown>[]>;
}

/**
 * A Postgres string literal that reads the same whatever
 * `standard_conforming_strings` is: an escape string, `\` and `'` doubled.
 */
export function postgresLiteral(value: string): string {
   return `E'${value.replace(/\\/g, "\\\\").replace(/'/g, "''")}'`;
}

/** A DuckDB string literal, where a backslash is never an escape. */
function duckdbLiteral(value: string): string {
   return `'${value.replace(/'/g, "''")}'`;
}

/**
 * The reader of DuckLake catalog `catalog`'s metadata tables, kept in
 * `metadataSchema` when the connection configures one. That schema is the
 * connection's own lake's: another lake attached on the connection with a
 * different metadata schema fails to read, and answers unsupported.
 */
function metadataReader(
   rows: CatalogRows,
   catalog: string,
   catalogType: string,
   metadataSchema: string | undefined,
   dialect: string,
): MetadataReader {
   // `ducklake_settings` names a Postgres catalog by the connection type's name.
   if (catalogType === POSTGRES.type) {
      const database = `${METADATA_CATALOG_PREFIX}${catalog}`;
      // What `postgres_query` runs is Postgres SQL, quoted as Postgres quotes.
      const pg = POSTGRES.attributes?.dialectName ?? POSTGRES.type;
      const ident = (name: string) => quoteIdentifier(name, pg);
      return {
         ref: (table) =>
            metadataSchema
               ? `${ident(metadataSchema)}.${ident(table)}`
               : ident(table),
         lit: postgresLiteral,
         run: (sql) =>
            rows(
               `SELECT * FROM postgres_query('${escapeSQL(database)}', '${escapeSQL(sql)}')`,
            ),
      };
   }
   // In process, the statement runs in the connection's own engine.
   const meta = metadataCatalogRef(catalog, metadataSchema);
   return {
      ref: (table) => `${meta}.${quoteIdentifier(table, dialect)}`,
      lit: duckdbLiteral,
      run: rows,
   };
}

/**
 * The live table `schema`.`table`'s id, its creation snapshot, and the
 * catalog's format.
 */
function tableIdSql(m: MetadataReader, schema: string, table: string): string {
   return (
      "SELECT t.table_id, " +
      `(SELECT min(c.begin_snapshot) FROM ${m.ref("ducklake_table")} c WHERE c.table_id = t.table_id) AS created, ` +
      `(SELECT value FROM ${m.ref("ducklake_metadata")} WHERE key = 'version' AND scope IS NULL) AS format ` +
      `FROM ${m.ref("ducklake_table")} t JOIN ${m.ref("ducklake_schema")} s ON s.schema_id = t.schema_id ` +
      `WHERE s.schema_name = ${m.lit(schema)} AND t.table_name = ${m.lit(table)} ` +
      "AND s.end_snapshot IS NULL AND t.end_snapshot IS NULL"
   );
}

/**
 * One row of what table `id`'s files record: the live data files' rows and
 * bytes (and how many record no rows), their live delete files' deletes and
 * bytes (and the rows of the files whose deletes are not counted), the
 * latest snapshot any of its files began or ended in, and its newest file id
 * with the snapshot that file began in.
 */
function filesSql(m: MetadataReader, id: number): string {
   const df = m.ref("ducklake_data_file");
   const del = m.ref("ducklake_delete_file");
   const live = `table_id = ${id} AND end_snapshot IS NULL`;
   const liveDels =
      `FROM ${del} d JOIN ${df} f ON f.data_file_id = d.data_file_id ` +
      `WHERE d.table_id = ${id} AND f.table_id = ${id} AND d.end_snapshot IS NULL AND f.end_snapshot IS NULL`;
   const snap = (t: string) =>
      `(SELECT max(greatest(begin_snapshot, coalesce(end_snapshot, begin_snapshot))) FROM ${t} WHERE table_id = ${id})`;
   const newest =
      `(SELECT data_file_id AS id, begin_snapshot FROM ${df} WHERE table_id = ${id} ` +
      `UNION ALL SELECT delete_file_id, begin_snapshot FROM ${del} WHERE table_id = ${id}) n`;
   return (
      "SELECT " +
      `(SELECT count(*) FROM ${df} WHERE ${live} AND record_count IS NULL) AS uncounted_files, ` +
      `(SELECT coalesce(sum(record_count), 0) FROM ${df} WHERE ${live}) AS file_rows, ` +
      `(SELECT coalesce(sum(file_size_bytes), 0) FROM ${df} WHERE ${live}) AS data_bytes, ` +
      `(SELECT coalesce(sum(d.delete_count), 0) ${liveDels}) AS deleted, ` +
      `(SELECT coalesce(sum(f.record_count), 0) ${liveDels} AND d.delete_count IS NULL) AS unknown_deletes_bound, ` +
      `(SELECT coalesce(sum(d.file_size_bytes), 0) ${liveDels}) AS delete_bytes, ` +
      `greatest(${snap(df)}, ${snap(del)}) AS files_snapshot, ` +
      `(SELECT max(id) FROM ${newest}) AS newest_file, ` +
      `(SELECT begin_snapshot FROM ${newest} ORDER BY id DESC LIMIT 1) AS newest_file_begin`
   );
}

/** The inlined-data tables of table `id`. */
function inlinedTablesSql(m: MetadataReader, id: number): string {
   return `SELECT table_name FROM ${m.ref("ducklake_inlined_data_tables")} WHERE table_id = ${id}`;
}

/**
 * An inlined row's snapshot columns, by the catalog's format: 1.1 prefixed
 * them (`_ducklake_begin_snapshot`) so they cannot meet a column of the
 * table's own.
 */
export function inlinedSnapshotColumns(format: unknown): {
   begin: string;
   end: string;
} {
   const [major, minor] = String(format ?? "")
      .split(".")
      .map(Number);
   return major > 1 || (major === 1 && minor >= 1)
      ? { begin: "_ducklake_begin_snapshot", end: "_ducklake_end_snapshot" }
      : { begin: "begin_snapshot", end: "end_snapshot" };
}

/** The live rows of the inlined-data tables `tables`, and their latest snapshot. */
function inlinedRowsSql(
   m: MetadataReader,
   tables: readonly string[],
   format: unknown,
): string {
   const { begin, end } = inlinedSnapshotColumns(format);
   const b = `"${begin}"`;
   const e = `"${end}"`;
   return (
      "SELECT coalesce(sum(n), 0) AS n, max(s) AS s FROM (" +
      tables
         .map(
            (t) =>
               `SELECT sum(CASE WHEN ${e} IS NULL THEN 1 ELSE 0 END) AS n, ` +
               `max(greatest(${b}, coalesce(${e}, ${b}))) AS s FROM ${m.ref(t)}`,
         )
         .join(" UNION ALL ") +
      ") x"
   );
}

/** The inlined-delete table of table `id`. */
function inlinedDeleteTable(id: number): string {
   return `ducklake_inlined_delete_${id}`;
}

/** The inlined deletes of rows of table `id`'s live data files, and their latest snapshot. */
function inlinedDeletesSql(m: MetadataReader, id: number): string {
   return (
      `SELECT count(*) AS n, max(begin_snapshot) AS s FROM ${m.ref(inlinedDeleteTable(id))} ` +
      `WHERE file_id IN (SELECT data_file_id FROM ${m.ref("ducklake_data_file")} WHERE table_id = ${id} AND end_snapshot IS NULL)`
   );
}

/**
 * The time of the latest of the snapshots `terms` that survives, or of the
 * snapshot that wrote file `newestFile` when that one is later: the first
 * snapshot, from the one the file began in, whose `next_file_id` is past it,
 * taken only when the snapshot just before it survives and is not.
 */
function lastModifiedSql(
   m: MetadataReader,
   terms: readonly number[],
   newestFile: { id: number; begin: number } | undefined,
): string {
   const snapshots = m.ref("ducklake_snapshot");
   const candidates = [
      ...(terms.length > 0 ? [`snapshot_id IN (${terms.join(", ")})`] : []),
      ...(newestFile
         ? [
              `snapshot_id = (SELECT w.snapshot_id FROM ${snapshots} w ` +
                 `JOIN ${snapshots} p ON p.snapshot_id = w.snapshot_id - 1 ` +
                 `WHERE w.snapshot_id >= ${newestFile.begin} AND w.next_file_id > ${newestFile.id} ` +
                 `AND p.next_file_id <= ${newestFile.id} ORDER BY w.snapshot_id LIMIT 1)`,
           ]
         : []),
   ];
   return (
      `SELECT snapshot_time FROM ${snapshots} WHERE ${candidates.length > 0 ? candidates.join(" OR ") : "false"} ` +
      "ORDER BY snapshot_id DESC LIMIT 1"
   );
}

/** Whether `error` is the catalog's "no such table" for `table`. */
function noSuchTable(error: unknown, table: string): boolean {
   const message = error instanceof Error ? error.message : String(error);
   return /does not exist/i.test(message) && message.includes(table);
}

/** A number the catalog's read gave, 0 when it gave none. */
function count(row: Record<string, unknown> | undefined, key: string): number {
   return catalogNumber(row?.[key]) ?? 0;
}

/** A safe integer the catalog's read gave, or undefined. */
function integer(value: unknown): number | undefined {
   const n = catalogNumber(value);
   return n !== null && Number.isSafeInteger(n) ? n : undefined;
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
   dialect: string,
): Promise<DuckLakeStats | undefined> {
   const [located, ...more] = await rows(lakeTableSql(parts));
   if (!located) return undefined;
   if (more.length > 0) {
      return { unsupported: "The table name matches more than one table" };
   }
   const catalog = String(located.database_name);
   const unread = (what: string, error: unknown) => {
      logger.warn("DuckLake catalog stats did not read", {
         read: what,
         code: errorCodeOf(error),
      });
      return { unsupported: "The DuckLake catalog's metadata did not read" };
   };
   let m: MetadataReader;
   let table: Record<string, unknown> | undefined;
   try {
      const [settings] = await rows(catalogTypeSql(catalog));
      m = metadataReader(
         rows,
         catalog,
         String(settings?.catalog_type ?? ""),
         metadataSchema,
         dialect,
      );
      [table] = await m.run(
         tableIdSql(m, String(located.schema_name), String(located.table_name)),
      );
   } catch (error) {
      return unread("table", error);
   }
   const id = integer(table?.table_id);
   if (id === undefined) {
      return { unsupported: "The DuckLake catalog does not list this table" };
   }
   let files: Record<string, unknown> | undefined;
   try {
      [files] = await m.run(filesSql(m, id));
   } catch (error) {
      return unread("files", error);
   }
   if (count(files, "uncounted_files") > 0) {
      return {
         unsupported:
            "The DuckLake catalog does not record the row count of every data file",
      };
   }
   // Every snapshot a term names; the latest that survives expiry answers.
   const terms = [table?.created, files?.files_snapshot]
      .map(integer)
      .filter((n): n is number => n !== undefined);
   let inlined = 0;
   try {
      const tables = (await m.run(inlinedTablesSql(m, id))).map((r) =>
         String(r.table_name),
      );
      if (tables.length > 0) {
         const [row] = await m.run(inlinedRowsSql(m, tables, table?.format));
         inlined = count(row, "n");
         const at = integer(row?.s);
         if (at !== undefined) terms.push(at);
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
      const [row] = await m.run(inlinedDeletesSql(m, id));
      inlinedDeletes = count(row, "n");
      const at = integer(row?.s);
      if (at !== undefined) terms.push(at);
   } catch (error) {
      if (!noSuchTable(error, inlinedDeleteTable(id))) {
         logger.warn("DuckLake inlined deletes did not read", {
            code: errorCodeOf(error),
         });
         unaccounted = fileRows - deleted;
      }
   }
   const newestId = integer(files?.newest_file);
   const newestBegin = integer(files?.newest_file_begin);
   let lastModified: string | null = null;
   try {
      const [row] = await m.run(
         lastModifiedSql(
            m,
            terms,
            newestId !== undefined && newestBegin !== undefined
               ? { id: newestId, begin: newestBegin }
               : undefined,
         ),
      );
      lastModified = catalogInstant(row?.snapshot_time);
   } catch (error) {
      // The rows still answer; only when they last changed is unread.
      logger.warn("DuckLake last modification did not read", {
         code: errorCodeOf(error),
      });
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
      bytes: count(files, "data_bytes") + count(files, "delete_bytes"),
      lastModified,
   };
}
