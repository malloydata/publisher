// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * DuckDB's SQL text (MotherDuck and DuckLake share the dialect): its catalog
 * table functions (`duckdb_tables()`, `duckdb_columns()`), `DESCRIBE`, and
 * its own error function.
 */

import { DUCKDB } from "../../../connections/types/duckdb";
import { MOTHERDUCK } from "../../../connections/types/motherduck";
import { sqlString as dialectString, TablePath } from "../../../core/quoting";
import {
   type Collation,
   DUCKDB_COLLATE_DEFINITIONS,
   duckdbDefaultCollation,
   duckdbTableCollations,
} from "../../domain/collation";
import {
   catalogNumber,
   type DialectSql,
   field,
   type StatsNumbers,
   UNREGISTERED_SQL,
} from "./port";

/**
 * A DuckDB session's attached catalogs (`database_name`, `type`) and its
 * current one (`current`): a table in a catalog of type `ducklake` holds a
 * 128-bit integer as a DOUBLE.
 */
const DUCKDB_CATALOGS_SQL =
   "SELECT database_name, type, current_database() AS current FROM duckdb_databases()";

/**
 * DuckDB: the relation `column` names is the one `segments` names. DuckDB
 * resolves names case-insensitively, and a two-part name as a catalog's
 * `main` schema or a schema of the current catalog: both are matched, so
 * either holder is seen.
 */
export function duckdbNameMatch(segments: string[], column: string): string {
   const lit = (v: string) => dialectString(v, "duckdb");
   const n = `lower(${column}) = lower(${lit(segments[segments.length - 1])})`;
   if (segments.length === 1) {
      return `${n} AND database_name = current_database() AND schema_name = current_schema()`;
   }
   if (segments.length === 2) {
      const a = lit(segments[0]);
      return (
         `${n} AND ((lower(database_name) = lower(${a}) AND schema_name = 'main') ` +
         `OR (database_name = current_database() AND lower(schema_name) = lower(${a})))`
      );
   }
   return (
      `${n} AND lower(database_name) = lower(${lit(segments[0])}) ` +
      `AND lower(schema_name) = lower(${lit(segments[1])})`
   );
}

/**
 * DuckDB's stats without a count, for a caller that declines one: the
 * table's `estimated_size` from `duckdb_tables()`, for a table in storage
 * DuckDB keeps itself: a database whose `duckdb_databases().type` is
 * `duckdb`, or `motherduck` (the type MotherDuck's documentation shows for
 * its databases, not yet observed here). A table of a catalog an extension
 * attaches (SQLite, Postgres, MySQL) reports that engine's guess instead,
 * which may fall below its rows; DuckLake is read from its own catalog
 * (`ducklake_table_stats.ts`). Those database types share the connection
 * types' spelling, so the SQL reads them from the registry entries, as
 * DuckLake's own catalog read does. It is the rows the
 * table's row groups hold: every committed insert raises it at once, and a
 * delete never lowers it (a checkpoint that drops whole deleted row groups
 * brings it back only so far), so it is never below the live rows, and may
 * be far above them after deletes. The answer says so: `rowCount` is that
 * figure, and `rowCountBand` runs from 0 to it, as DuckLake's runs down by
 * the most its unaccounted deletes could remove. A table in any other
 * storage reads no row (`not_found`), and its caller answers unsupported.
 */
export function duckdbStorageEstimateRead(parts: readonly string[]): {
   sql: string;
   method: "catalog";
   read(rows: Record<string, unknown>[]): StatsNumbers | "not_found";
} {
   return {
      sql:
         "SELECT estimated_size AS n FROM duckdb_tables() " +
         `WHERE NOT internal AND ${duckdbNameMatch([...parts], "table_name")} ` +
         `AND database_name IN (SELECT database_name FROM duckdb_databases() WHERE type IN ('${DUCKDB.type}', '${MOTHERDUCK.type}'))`,
      method: "catalog",
      read: (rows) => {
         if (rows.length !== 1) return "not_found";
         const n = catalogNumber(field(rows[0], "n"));
         if (n === null || n < 0) return "not_found";
         return {
            rowCount: n,
            rowCountBand: { low: 0, high: n },
            bytes: null,
            lastModified: null,
         };
      },
   };
}

export const DUCKDB_SQL: DialectSql = Object.freeze({
   ...UNREGISTERED_SQL,
   relationProbe(segments: string[]): string {
      const match = (column: string) => duckdbNameMatch(segments, column);
      return (
         `SELECT 'VIEW' AS kind, comment, database_name AS location_database, schema_name AS location_schema, view_name AS location_name ` +
         `FROM duckdb_views() WHERE NOT internal AND ${match("view_name")} ` +
         `UNION ALL SELECT 'TABLE' AS kind, comment, database_name AS location_database, schema_name AS location_schema, table_name AS location_name ` +
         `FROM duckdb_tables() WHERE ${match("table_name")}`
      );
   },
   targetColumnsProbe(
      this: DialectSql,
      segments: string[],
      _dialect: string,
      alias: string,
      typeAlias: string,
   ): string {
      // `duckdb_columns()`: an attached DuckLake catalog has no
      // `information_schema`, and `DESCRIBE` throws on an absent table where this
      // function's contract needs an empty answer. The path resolves as DuckDB
      // resolves the name the build created: a bare name in the session's
      // catalog and schema; `a.b` a schema of the session's catalog, else a
      // catalog's default schema; `a.b.c` a catalog, schema and table.
      const lit = (v: string) => `'${this.escape(v)}'`;
      const table = lit(segments[segments.length - 1]);
      const where =
         segments.length >= 3
            ? `database_name = ${lit(segments[segments.length - 3])}
                AND schema_name = ${lit(segments[segments.length - 2])}`
            : segments.length === 2
              ? `((database_name = current_database()
                  AND schema_name = ${lit(segments[0])})
                OR (database_name = ${lit(segments[0])}
                  AND schema_name = 'main'
                  AND NOT EXISTS (SELECT 1 FROM duckdb_tables()
                    WHERE database_name = current_database()
                      AND schema_name = ${lit(segments[0])}
                      AND table_name = ${table})))`
              : `database_name = current_database()
                AND schema_name = current_schema()`;
      return `SELECT column_name AS ${alias}, data_type AS ${typeAlias}
              FROM duckdb_columns()
              WHERE ${where}
                AND table_name = ${table}
              ORDER BY column_index`;
   },
   deltaColumnTypes: (sql: string, columns: readonly string[]) => ({
      sql: `DESCRIBE (${sql})`,
      typesOf: (rows: Record<string, unknown>[]) => {
         const wanted = new Set(columns);
         return new Map(
            rows.flatMap((r) =>
               typeof r["column_name"] === "string" &&
               typeof r["column_type"] === "string" &&
               wanted.has(r["column_name"])
                  ? [[r["column_name"], r["column_type"]] as const]
                  : [],
            ),
         );
      },
   }),
   passesUnless: (failing: string, text: string) =>
      `(CASE WHEN ${failing} THEN error(${text}) END) IS NULL`,
   nativeTypeCatalogRead: (
      _parts: string[],
      _dialect: string,
      quoted: string,
   ) => ({
      sql: `DESCRIBE ${quoted}`,
      read: (r: Record<string, unknown>) => ({
         name: String(field(r, "column_name")),
         type: String(field(r, "column_type")),
      }),
   }),
   relationDescribe: (path: string) => `DESCRIBE SELECT * FROM ${path}`,
   nativeTypeCatalogBatches(this: DialectSql, tables, dialect) {
      return tables.map((t) => {
         const parts = [...t.parts];
         const single = this.nativeTypeCatalogRead(
            parts,
            dialect,
            TablePath.render(parts, dialect),
         )!;
         return {
            sql: single.sql,
            keys: [t.key],
            columnsOf: (rows: Record<string, unknown>[]) =>
               new Map([[t.key, rows.map(single.read)]]),
            attachedCatalogs: {
               sql: DUCKDB_CATALOGS_SQL,
               catalog: t.parts.length >= 3 ? t.parts[0] : undefined,
            },
         };
      });
   },
   collationCatalogBatches(this: DialectSql, tables, dialect) {
      const lit = (v: string) => this.literal(v, dialect);
      return tables.map((t) => {
         // A two-part name is a catalog's table or a schema's, as DuckDB
         // resolves it: either matches.
         const [p0, p1] = t.parts;
         const qualifier =
            t.parts.length >= 3
               ? ` AND lower(database_name) = lower(${lit(p0)}) AND lower(schema_name) = lower(${lit(p1)})`
               : t.parts.length === 2
                 ? ` AND (lower(schema_name) = lower(${lit(p0)}) OR lower(database_name) = lower(${lit(p0)}))`
                 : "";
         return {
            sql:
               "SELECT sql, current_setting('default_collation') AS dc " +
               "FROM duckdb_tables() WHERE NOT internal " +
               `AND lower(table_name) = lower(${lit(t.parts[t.parts.length - 1])})` +
               qualifier,
            keys: [t.key],
            collationsOf: (rows: Record<string, unknown>[]) => {
               const defs = rows
                  .map((r) => field(r, "sql"))
                  .filter((d): d is string => typeof d === "string");
               // Not found, or found in more than one schema: unread.
               return defs.length === 1
                  ? new Map([
                       [
                          t.key,
                          {
                             ...duckdbTableCollations(defs[0]),
                             defaultCollation: duckdbDefaultCollation(
                                field(rows[0], "dc"),
                             ),
                          },
                       ],
                    ])
                  : new Map();
            },
         };
      });
   },
   liveCollationReads: (sql: string, columns: readonly string[]) => ({
      statements: [
         "SELECT current_setting('default_collation') AS c",
         DUCKDB_COLLATE_DEFINITIONS,
      ],
      judge: ([setting, defs]: Record<string, unknown>[][]) => {
         const binary =
            !/\bcollate\b/i.test(sql) &&
            String(setting?.[0]?.c ?? "").trim() === "" &&
            Number(defs?.[0]?.n ?? 1) === 0;
         const judged: Collation = binary ? "binary" : "unknown";
         return new Map(columns.map((c) => [c, judged]));
      },
   }),
   readsTableMetadata: true,
   readsThroughDuckDBGate: true,
   relationKindRead: (parts: readonly string[]) => {
      const segments = [...parts];
      return {
         sql:
            "SELECT " +
            `(SELECT count(*) FROM duckdb_tables() WHERE NOT internal AND ${duckdbNameMatch(segments, "table_name")}) AS tables, ` +
            `(SELECT count(*) FROM duckdb_views() WHERE NOT internal AND ${duckdbNameMatch(segments, "view_name")}) AS views`,
         read: ([row]: Record<string, unknown>[]) => {
            const tables = row ? catalogNumber(field(row, "tables")) : 0;
            const views = row ? catalogNumber(field(row, "views")) : 0;
            const total = (tables ?? 0) + (views ?? 0);
            if (total === 0) return "not_found";
            if (total > 1) return "ambiguous";
            return tables === 1 ? "table" : "view";
         },
      };
   },
   defaultCollationRead: () => "fromCollations",
   tableStatsRead: (
      _parts: readonly string[],
      _dialect: string,
      quoted: string,
   ) => ({
      sql: `SELECT count(*) AS n FROM ${quoted}`,
      method: "counted",
      read: ([row]: Record<string, unknown>[]) => ({
         rowCount: row ? catalogNumber(field(row, "n")) : null,
         bytes: null,
         lastModified: null,
      }),
   }),
   nonFiniteWatermark: (column: string, numeric: boolean) =>
      numeric ? `NOT isfinite(${column}::DOUBLE)` : `NOT isfinite(${column})`,
   bytewiseWatermark: (column: string) => column,
} satisfies DialectSql);
