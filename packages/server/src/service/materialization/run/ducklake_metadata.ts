// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reading a DuckLake catalog's own metadata tables (`ducklake_table`,
 * `ducklake_schema`, …) from a session that attached the catalog: on a
 * Postgres catalog through `postgres_query`, in Postgres; on any other, in
 * DuckDB over the attached metadata catalog. Either way in the catalog's
 * configured `metadataSchema`, when it names one.
 */

import { escapeSQL } from "../../duckdb/duckdb_session_setup";
import { POSTGRES_ESCAPE, stringLiteral } from "../domain/sql_literal";
import {
   METADATA_CATALOG_PREFIX,
   metadataCatalogRef,
} from "../../connections/types/ducklake_catalog";
import { POSTGRES } from "../../connections/types/postgres";
import { duckdbLiteral, quoteIdentifier } from "../../core/quoting";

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
   /**
    * A boolean expression, true when the metadata table named by the string
    * expression `name` exists. Only a Postgres catalog has one: an in-process
    * metadata catalog is hidden from DuckDB's own, so its tables cannot be
    * listed, only read.
    */
   exists?(name: string): string;
   run(sql: string): Promise<Record<string, unknown>[]>;
}

/**
 * A Postgres string literal that reads the same whatever
 * `standard_conforming_strings` is: an escape string, `\` and `'` doubled.
 */
export const postgresLiteral = (value: string): string =>
   stringLiteral(value, POSTGRES_ESCAPE);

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
         // `pg_tables` lists a table the role cannot read too, so one it cannot read is not taken for absent; an
         // unqualified name resolves through the whole search_path, so the check searches the same schemas.
         exists: (name) =>
            "EXISTS (SELECT 1 FROM pg_catalog.pg_tables WHERE schemaname " +
            `${metadataSchema ? `= ${postgresLiteral(metadataSchema)}` : "= ANY (current_schemas(false))"} AND tablename = ${name})`,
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
 * The live table `schema`.`table`'s id, its creation snapshot, the catalog's
 * format and, where the reader can tell (a Postgres catalog), whether the
 * catalog holds an inlined-delete table for it (`has_inlined_deletes`): a
 * read of one that is absent fails the statement.
 */
export function tableIdSql(
   m: MetadataReader,
   schema: string,
   table: string,
): string {
   return (
      "SELECT t.table_id, " +
      `(SELECT min(c.begin_snapshot) FROM ${m.ref("ducklake_table")} c WHERE c.table_id = t.table_id) AS created, ` +
      `(SELECT value FROM ${m.ref("ducklake_metadata")} WHERE key = 'version' AND scope IS NULL) AS format` +
      (m.exists
         ? `, ${m.exists(`'ducklake_inlined_delete_' || CAST(t.table_id AS VARCHAR)`)} AS has_inlined_deletes`
         : "") +
      " " +
      `FROM ${m.ref("ducklake_table")} t JOIN ${m.ref("ducklake_schema")} s ON s.schema_id = t.schema_id ` +
      `WHERE s.schema_name = ${m.lit(schema)} AND t.table_name = ${m.lit(table)} ` +
      "AND s.end_snapshot IS NULL AND t.end_snapshot IS NULL"
   );
}

/** A live table of a DuckLake catalog, and its id. */
export interface LiveTable {
   schema: string;
   table: string;
   id: number;
}

/**
 * The live tables of DuckLake catalog `catalog`, every schema's, or those
 * `only` names: one statement, whatever their number. Throws when the
 * metadata cannot be read, or its answer is not one of tables: a caller fails
 * closed.
 */
export async function liveTables(
   rows: CatalogRows,
   catalog: string,
   metadataSchema: string | undefined,
   dialect: string,
   only?: { schema: string; tables: readonly string[] },
): Promise<LiveTable[]> {
   const m = await metadataReader(rows, catalog, metadataSchema, dialect);
   // One row, the tables as three lists (a runner may cap the rows).
   const [row] = await m.run(
      "SELECT array_agg(t.table_id ORDER BY t.table_id) AS ids, array_agg(t.table_name ORDER BY t.table_id) AS names, " +
         "array_agg(s.schema_name ORDER BY t.table_id) AS schemas " +
         `FROM ${m.ref("ducklake_table")} t JOIN ${m.ref("ducklake_schema")} s ON s.schema_id = t.schema_id ` +
         "WHERE s.end_snapshot IS NULL AND t.end_snapshot IS NULL" +
         (only
            ? ` AND s.schema_name = ${m.lit(only.schema)} AND t.table_name IN (${only.tables.map((t) => m.lit(t)).join(", ")})`
            : ""),
   );
   const { ids, names, schemas } = row ?? {};
   // `array_agg` over no rows is SQL NULL; any other shape is a misread, never "no tables".
   if (ids === null && names === null && schemas === null) return [];
   const unreadable = () =>
      new Error(`The live tables of catalog '${catalog}' could not be read.`);
   if (
      !Array.isArray(ids) ||
      !Array.isArray(names) ||
      !Array.isArray(schemas) ||
      names.length !== ids.length ||
      schemas.length !== ids.length
   ) {
      throw unreadable();
   }
   return ids.map((value: unknown, i) => {
      const id = value === null ? NaN : Number(value);
      if (!Number.isSafeInteger(id)) throw unreadable();
      return { schema: String(schemas[i]), table: String(names[i]), id };
   });
}

/**
 * The ids of the live tables among `tables` of DuckLake catalog `catalog`'s
 * schema `schema`, by name ({@link liveTables}). A table the catalog does not
 * hold is absent.
 */
export async function liveTableIds(
   rows: CatalogRows,
   catalog: string,
   metadataSchema: string | undefined,
   schema: string,
   tables: readonly string[],
   dialect: string,
): Promise<Map<string, number>> {
   if (tables.length === 0) return new Map();
   const found = await liveTables(rows, catalog, metadataSchema, dialect, {
      schema,
      tables,
   });
   return new Map(found.map((t) => [t.table, t.id]));
}
