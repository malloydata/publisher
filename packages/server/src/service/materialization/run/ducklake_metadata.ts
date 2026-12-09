// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reading a DuckLake catalog's own metadata tables (`ducklake_table`,
 * `ducklake_schema`, …) from a session that attached the catalog: on a
 * Postgres catalog through `postgres_query`, in Postgres; on any other, in
 * DuckDB over the attached metadata catalog. Either way in the catalog's
 * configured `metadataSchema`, when it names one.
 */

import { escapeSQL } from "../../duckdb_session_setup";
import {
   METADATA_CATALOG_PREFIX,
   metadataCatalogRef,
} from "../../dialects/ducklake_catalog";
import { POSTGRES } from "../../dialects/postgres";
import { quoteIdentifier } from "../../quoting";

/** Runs a statement on the session, its rows back. */
export type CatalogRows = (sql: string) => Promise<Record<string, unknown>[]>;

/**
 * How statements reach one catalog's metadata tables: `ref` names a table,
 * `run` runs a statement written in the SQL both engines read. On a
 * Postgres catalog it runs in Postgres whole; on any other, in DuckDB over
 * the attached metadata catalog.
 */
export interface MetadataReader {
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

/** The kind of database DuckLake catalog `catalog` keeps its metadata in. */
function catalogTypeSql(catalog: string): string {
   return `SELECT catalog_type FROM ducklake_settings('${escapeSQL(catalog)}')`;
}

/**
 * The reader of DuckLake catalog `catalog`'s metadata tables (the alias the
 * session attached it as), kept in `metadataSchema` when the connection
 * configures one. That schema is the connection's own lake's: another lake
 * attached on the connection with a different metadata schema fails to
 * read.
 */
export async function metadataReader(
   rows: CatalogRows,
   catalog: string,
   metadataSchema: string | undefined,
   dialect: string,
): Promise<MetadataReader> {
   const [settings] = await rows(catalogTypeSql(catalog));
   // `ducklake_settings` names a Postgres catalog by the connection type's name.
   if (String(settings?.catalog_type ?? "") === POSTGRES.type) {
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
export function tableIdSql(
   m: MetadataReader,
   schema: string,
   table: string,
): string {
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
 * The ids of the live tables among `tables` of DuckLake catalog `catalog`'s
 * schema `schema`, by name: one statement, whatever their number. A table
 * the catalog does not hold is absent. Throws when the metadata cannot be
 * read: a caller fails closed.
 */
export async function liveTableIds(
   rows: CatalogRows,
   catalog: string,
   metadataSchema: string | undefined,
   schema: string,
   tables: readonly string[],
   dialect: string,
): Promise<Map<string, number>> {
   const ids = new Map<string, number>();
   if (tables.length === 0) return ids;
   const m = await metadataReader(rows, catalog, metadataSchema, dialect);
   // One row, the tables as two lists (a runner may cap the rows).
   const [row] = await m.run(
      "SELECT array_agg(t.table_id ORDER BY t.table_id) AS ids, array_agg(t.table_name ORDER BY t.table_id) AS names " +
         `FROM ${m.ref("ducklake_table")} t JOIN ${m.ref("ducklake_schema")} s ON s.schema_id = t.schema_id ` +
         `WHERE s.schema_name = ${m.lit(schema)} AND t.table_name IN (${tables.map((t) => m.lit(t)).join(", ")}) ` +
         "AND s.end_snapshot IS NULL AND t.end_snapshot IS NULL",
   );
   const found = Array.isArray(row?.ids) ? (row.ids as unknown[]) : [];
   const names = Array.isArray(row?.names) ? (row.names as unknown[]) : [];
   found.forEach((value, i) => {
      const id = Number(value);
      if (Number.isSafeInteger(id)) ids.set(String(names[i]), id);
   });
   return ids;
}
