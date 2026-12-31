// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Trino's and Presto's SQL text: a lower-casing `information_schema` whose
 * `data_type` carries a decimal's precision, and Trino's table comments in
 * `system.metadata`. Presto reads no comment: a Presto table is never read
 * as marked, only as a package's by its records.
 */

import { type DialectSql, foldedTablesView, UNREGISTERED_SQL } from "./port";

/** Trino's and Presto's own columns of the catalog read. */
const TRINO_FAMILY = {
   ...UNREGISTERED_SQL,
   // No precision columns: `data_type` carries them (`decimal(38,0)`).
   informationSchemaPrecision: "",
} satisfies DialectSql;

export const TRINO_SQL: DialectSql = Object.freeze({
   ...TRINO_FAMILY,
   relationProbe(this: DialectSql, segments: string[], dialect: string) {
      // It folds identifiers to lower case. A one- or two-part name is in
      // the session's catalog, whose information_schema answers bare.
      const lit = (v: string) => this.literal(v, dialect);
      const schema =
         segments.length > 1
            ? `lower(${lit(segments[segments.length - 2])})`
            : "current_schema";
      return (
         `SELECT t.table_type AS kind, c.comment AS comment, ` +
         `t.table_catalog AS location_database, t.table_schema AS location_schema, t.table_name AS location_name FROM ${foldedTablesView(segments, dialect)} t ` +
         `LEFT JOIN system.metadata.table_comments c ON c.catalog_name = t.table_catalog ` +
         `AND c.schema_name = t.table_schema AND c.table_name = t.table_name ` +
         `WHERE t.table_schema = ${schema} AND t.table_name = lower(${lit(segments[segments.length - 1])})`
      );
   },
} satisfies DialectSql);

export const PRESTO_SQL: DialectSql = Object.freeze({
   ...TRINO_FAMILY,
   // Probed by the ownership mark's own query, with no comment.
   ownedTableProbe(this: DialectSql, segments: string[], dialect: string) {
      const lit = (v: string) => this.literal(v, dialect);
      const schema =
         segments.length > 1
            ? `lower(${lit(segments[segments.length - 2])})`
            : "current_schema";
      return (
         `SELECT table_type AS kind, CAST(NULL AS varchar) AS comment, ` +
         `table_catalog AS location_database, table_schema AS location_schema, table_name AS location_name FROM ${foldedTablesView(segments, dialect)} ` +
         `WHERE table_schema = ${schema} AND table_name = lower(${lit(segments[segments.length - 1])})`
      );
   },
} satisfies DialectSql);
