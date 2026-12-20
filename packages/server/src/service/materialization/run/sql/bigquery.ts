// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * BigQuery's SQL text (Malloy's `standardsql`): its per-dataset
 * `INFORMATION_SCHEMA` and `__TABLES__`, its table options, its escaped
 * string literal, and its NUMERIC and BIGNUMERIC literals.
 */

import {
   relationKindWords,
   type RelationKind,
} from "../../../connections/types/types";
import { TablePath } from "../../../core/quoting";
import {
   bigqueryColumnCollation,
   type TableCollations,
} from "../../domain/collation";
import {
   BACKSLASH_LINE_BREAKS,
   escapeStringBody,
} from "../../domain/sql_literal";
import {
   catalogInstant,
   catalogNumber,
   type DialectSql,
   field,
   type NativeColumn,
   perContainer,
   RelationProbeUnsupportedError,
   type StatsRead,
   UNREGISTERED_SQL,
} from "./port";

/**
 * BigQuery's cost columns, selected by the query that already locates the
 * read's result table. They must ride on that query: a script's child job is
 * reachable only through its parent, so a separate lookup keyed on the child
 * id finds nothing.
 */
export const BIGQUERY_COST_COLUMNS = `
   total_slot_time_ms,
   json_extract_string(statistics, '$.query.totalBytesProcessed') AS bytes_processed,
   json_extract_string(statistics, '$.query.totalBytesBilled')    AS bytes_billed,
   json_extract_string(statistics, '$.query.cacheHit')            AS cache_hit`;

/** The largest magnitude an INT64 literal holds. */
const INT64_MAX = 2n ** 63n - 1n;

/**
 * A number bound on BigQuery: a bare integer literal is an INT64, invalid
 * past 2^63, and a bare decimal a FLOAT64, which rounds one with more digits
 * than a double holds, so such a bound is spelled as the narrower of NUMERIC
 * and BIGNUMERIC that holds it. Everything a bare literal already carried
 * exactly stays bare.
 */
function bigQueryNumberLiteral(text: string): string {
   if (/[eE]/.test(text)) return text;
   const [whole, fraction = ""] = text.replace(/^-/, "").split(".");
   if (fraction === "") {
      const n = BigInt(text);
      if (n <= INT64_MAX && n >= -INT64_MAX - 1n) return text;
   } else if (String(Number(text)) === text) {
      return text;
   }
   const integerDigits = whole.replace(/^0+/, "").length;
   if (integerDigits <= 29 && fraction.length <= 9) return `NUMERIC '${text}'`;
   if (integerDigits <= 38 && fraction.length <= 38) {
      return `BIGNUMERIC '${text}'`;
   }
   return text;
}

/**
 * BigQuery's `__TABLES__.type` (a table, a view, an external table), named
 * as a table read with `include=collations` names the same relation.
 */
const BIGQUERY_TABLE_TYPES: Readonly<Record<string, RelationKind>> = {
   "1": "table",
   "2": "view",
   "3": "foreign_table",
};

/**
 * BigQuery: the dataset's own `__TABLES__`, which an account scoped to that
 * dataset may read (the region-wide `TABLE_STORAGE` view refuses it).
 * Exact: BigQuery keeps the counts, for a table; a view's or an external
 * table's row count reads 0, so neither has stats.
 */
function bigqueryStatsRead(
   row: DialectSql,
   parts: readonly string[],
   dialect: string,
): StatsRead {
   const table = parts[parts.length - 1];
   return {
      sql:
         "SELECT row_count, size_bytes, last_modified_time, type " +
         `FROM ${TablePath.render(parts.slice(0, -1), dialect)}.__TABLES__ ` +
         `WHERE table_id = ${row.literal(table, dialect)}`,
      method: "catalog",
      read: ([found]) => {
         if (found === undefined) return "not_found";
         const type = String(field(found, "type") ?? "1");
         if (type !== "1") {
            return {
               notATable: relationKindWords(
                  BIGQUERY_TABLE_TYPES[type] ?? "relation",
                  dialect,
               ),
            };
         }
         return {
            rowCount: catalogNumber(field(found, "row_count")),
            bytes: catalogNumber(field(found, "size_bytes")),
            lastModified: catalogInstant(field(found, "last_modified_time")),
         };
      },
   };
}

export const BIGQUERY_SQL: DialectSql = Object.freeze({
   ...UNREGISTERED_SQL,
   escape: (value: string) => escapeStringBody(value, BACKSLASH_LINE_BREAKS),
   relationProbe(this: DialectSql, segments: string[], dialect: string) {
      const name = segments[segments.length - 1];
      if (segments.length < 2) {
         throw new RelationProbeUnsupportedError(
            `a BigQuery name needs a dataset-qualified name, not '${name}'`,
         );
      }
      const schema = `${TablePath.render(segments.slice(0, -1), dialect)}.INFORMATION_SCHEMA`;
      return (
         `SELECT t.table_type AS kind, o.option_value AS comment, ` +
         `t.table_catalog AS location_database, t.table_schema AS location_schema, t.table_name AS location_name ` +
         `FROM ${schema}.TABLES t LEFT JOIN ${schema}.TABLE_OPTIONS o ` +
         `ON o.table_name = t.table_name AND o.option_name = 'description' ` +
         `WHERE t.table_name = ${this.literal(name, dialect)}`
      );
   },
   tableComment: (
      _segments: string[],
      _comment: string,
      _dialect: string,
      table: string,
      literal: string,
   ) => `ALTER TABLE ${table} SET OPTIONS(description = ${literal})`,
   watermarkText: (_malloyType: "date" | "timestamp", expression: string) =>
      `CAST(${expression} AS STRING)`,
   numberLiteral: bigQueryNumberLiteral,
   numberText: (expression: string) => `CAST(${expression} AS STRING)`,
   transactionKeywords: Object.freeze({
      begin: "BEGIN TRANSACTION",
      commit: "COMMIT TRANSACTION",
      rollback: "ROLLBACK TRANSACTION",
   }),
   passesUnless: (failing: string, text: string) =>
      `(CASE WHEN ${failing} THEN ERROR(${text}) END) IS NULL`,
   nativeTypeCatalogRead(this: DialectSql, parts, dialect) {
      if (parts.length < 2) return undefined;
      const table = parts[parts.length - 1];
      const dataset = TablePath.render(parts.slice(0, -1), dialect);
      return {
         sql:
            `SELECT column_name, data_type FROM ${dataset}.INFORMATION_SCHEMA.COLUMNS ` +
            `WHERE table_name = ${this.literal(table, dialect)} ORDER BY ordinal_position`,
         read: (r: Record<string, unknown>) => ({
            name: String(field(r, "column_name")),
            type: String(field(r, "data_type")),
         }),
      };
   },
   nativeTypeCatalogBatches(this: DialectSql, tables, dialect) {
      const lit = (v: string) => this.literal(v, dialect);
      const tableOf = (t: { parts: readonly string[] }) =>
         t.parts[t.parts.length - 1];
      return perContainer(tables).map((batch) => ({
         sql:
            "SELECT table_name, column_name, data_type FROM " +
            `${TablePath.render(batch[0].parts.slice(0, -1), dialect)}.INFORMATION_SCHEMA.COLUMNS ` +
            `WHERE table_name IN (${batch.map((t) => lit(tableOf(t))).join(", ")}) ` +
            "ORDER BY table_name, ordinal_position",
         keys: batch.map((t) => t.key),
         columnsOf: (rows: Record<string, unknown>[]) => {
            const out = new Map<string, NativeColumn[]>();
            for (const t of batch) {
               const own = rows.filter(
                  (r) => String(field(r, "table_name")) === tableOf(t),
               );
               if (own.length === 0) continue;
               out.set(
                  t.key,
                  own.map((r) => ({
                     name: String(field(r, "column_name")),
                     type: String(field(r, "data_type")),
                  })),
               );
            }
            return out;
         },
      }));
   },
   collationCatalogBatches(this: DialectSql, tables, dialect) {
      const lit = (v: string) => this.literal(v, dialect);
      const tableOf = (t: { parts: readonly string[] }) =>
         t.parts[t.parts.length - 1];
      return perContainer(tables).map((batch) => ({
         sql:
            "SELECT table_name, column_name, collation_name FROM " +
            `${TablePath.render(batch[0].parts.slice(0, -1), dialect)}.INFORMATION_SCHEMA.COLUMNS ` +
            `WHERE table_name IN (${batch.map((t) => lit(tableOf(t))).join(", ")})`,
         keys: batch.map((t) => t.key),
         collationsOf: (rows: Record<string, unknown>[]) => {
            const out = new Map<string, TableCollations>();
            for (const t of batch) {
               const own = rows.filter(
                  (r) => String(field(r, "table_name")) === tableOf(t),
               );
               if (own.length === 0) continue;
               out.set(t.key, {
                  byColumn: new Map(
                     own.map((r) => [
                        String(field(r, "column_name")),
                        bigqueryColumnCollation(field(r, "collation_name")),
                     ]),
                  ),
                  otherwise: null,
               });
            }
            return out;
         },
      }));
   },
   readsTableMetadata: true,
   defaultCollationRead(this: DialectSql, parts, dialect) {
      if (parts.length < 2) return undefined;
      return {
         sql:
            `SELECT option_value FROM ${TablePath.render(parts.slice(0, -1), dialect)}.INFORMATION_SCHEMA.TABLE_OPTIONS ` +
            `WHERE table_name = ${this.literal(parts[parts.length - 1], dialect)} ` +
            "AND option_name = 'default_collation_name'",
         // The option's value is a string literal, quotes and all.
         judge: ([row]: Record<string, unknown>[]) => {
            const value = row ? field(row, "option_value") : undefined;
            return bigqueryColumnCollation(
               typeof value === "string"
                  ? value.replace(/^"(.*)"$/, "$1")
                  : undefined,
            );
         },
      };
   },
   tableStatsRead(this: DialectSql, parts, dialect) {
      return parts.length < 2
         ? undefined
         : bigqueryStatsRead(this, parts, dialect);
   },
   // Malloy's `timestamp` on BigQuery is its TIMESTAMP, a UTC instant (the
   // dialect maps DATETIME to `sql native`, rendered by the caller), so its
   // literal names UTC explicitly.
   timestampLiteral: (text: string) => `TIMESTAMP '${text}+00'`,
   // A NUMERIC holds no such value; a FLOAT64 may. Dates and timestamps are
   // always finite.
   nonFiniteWatermark: (column: string, numeric: boolean) =>
      numeric
         ? `(IS_NAN(CAST(${column} AS FLOAT64)) OR IS_INF(CAST(${column} AS FLOAT64)))`
         : undefined,
   bytewiseWatermark: (column: string) => `COLLATE(${column}, '')`,
} satisfies DialectSql);
