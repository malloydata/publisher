// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Databricks' SQL text: its backslash-escaped literal and its lower-casing
 * `information_schema`.
 */

import {
   BACKSLASH,
   stringLiteral,
} from "../../materialization/domain/sql_literal";
import { type DialectSql, foldedTablesView, UNREGISTERED_SQL } from "./port";

export const DATABRICKS_SQL: DialectSql = Object.freeze({
   ...UNREGISTERED_SQL,
   // Main's literal form, a backslash-escaped quote.
   literal: (value: string) => stringLiteral(value, BACKSLASH),
   relationProbe(this: DialectSql, segments: string[], dialect: string) {
      // It folds identifiers to lower case. A one- or two-part name is in
      // the session's catalog, whose information_schema answers bare.
      const lit = (v: string) => this.literal(v, dialect);
      const schema =
         segments.length > 1
            ? `lower(${lit(segments[segments.length - 2])})`
            : "current_schema()";
      return (
         `SELECT table_type AS kind, comment, ` +
         `table_catalog AS location_database, table_schema AS location_schema, table_name AS location_name FROM ${foldedTablesView(segments, dialect)} ` +
         `WHERE table_schema = ${schema} AND table_name = lower(${lit(segments[segments.length - 1])})`
      );
   },
   numberText: (expression: string) => `CAST(${expression} AS STRING)`,
   // A DOUBLE or FLOAT may hold them; a decimal casts to a finite double.
   // Dates and timestamps are always finite.
   nonFiniteWatermark: (column: string, numeric: boolean) =>
      numeric
         ? `(isnan(CAST(${column} AS DOUBLE)) OR abs(CAST(${column} AS DOUBLE)) = double('Infinity'))`
         : undefined,
} satisfies DialectSql);
