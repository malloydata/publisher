// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Connection } from "@malloydata/malloy";
import { logger } from "../../logger";
import { dialectOfConnectionType } from "./connection_type";
import { doubledQuoteString, sqlString } from "../core/quoting";

/**
 * Connection types this module cannot write a literal for.
 *
 * It reaches nothing today: `getSchemasForBigQuery` and `listTablesForBigQuery`
 * both go through the @google-cloud/bigquery client and never build SQL. This
 * exists so that if a BigQuery SQL path is ever added, it throws on the first
 * call, and the gap reads as a decision rather than an omission.
 */
const UNSUPPORTED_LITERAL_DIALECTS = new Map([
   [
      "bigquery",
      "BigQuery introspection goes through the @google-cloud/bigquery client instead of building SQL.",
   ],
]);

/**
 * A SQL string literal (quotes included) for the dialect of the connection
 * it will run against: {@link sqlString} for the connection type's dialect
 * ({@link dialectOfConnectionType}).
 *
 * Takes the CONNECTION TYPE rather than a dialect or a boolean on purpose: a
 * call site that passes the connection it already has cannot name the wrong
 * one. No type at all, and a `publisher` proxy (whose dialect is the
 * remote's), double the quote. A type that IS given but has no dialect throws
 * rather than inherit a spelling nobody chose, and BigQuery throws (see
 * UNSUPPORTED_LITERAL_DIALECTS).
 *
 * Lives here rather than in db_utils because gcs_s3_utils needs it too, and
 * gcs_s3_utils cannot import db_utils: db_utils imports IT, so that is a cycle.
 */
export function sqlLiteralForType(
   value: string,
   connectionType?: string,
): string {
   const type = (connectionType ?? "").toLowerCase();
   const unsupported = UNSUPPORTED_LITERAL_DIALECTS.get(type);
   if (unsupported) {
      throw new Error(
         `Cannot build a SQL literal for "${type}". ${unsupported}`,
      );
   }
   if (type === "" || type === "publisher") return sqlString(value, "");
   if (type === "mysql") {
      return `'${value.replace(/\\/g, "\\\\").replace(/'/g, "''")}'`;
   }
   // SQL Server introspection keeps main's literal form; its callers add `N`.
   if (type === "sqlserver") return doubledQuoteString(value);
   const dialect = dialectOfConnectionType(type);
   if (dialect === undefined) {
      throw new Error(
         `Unclassified SQL dialect "${connectionType}": give it a dialect in connection_type.ts before building SQL for it, or add it to UNSUPPORTED_LITERAL_DIALECTS in introspection_sql.ts.`,
      );
   }
   return sqlString(value, dialect);
}

/**
 * Row cap for schema-introspection queries.
 *
 * These read metadata rather than user data, and one row is one COLUMN, so a
 * modest warehouse produces far more rows than any query default anticipates:
 * 500 tables averaging 20 columns is 10,000 rows.
 *
 * This exists because several Malloy drivers apply a small default when the
 * caller passes no `rowLimit`, and the defaults are not uniform:
 *
 * - DuckDB, BigQuery and Trino default to **10**.
 * - Postgres has a 1000-row default that its runner does not actually apply.
 * - Snowflake and MySQL apply no default at all.
 *
 * So on DuckDB, BigQuery and Trino an unlimited-looking introspection query was
 * silently truncated to ten rows. It did not fail, it returned a schema that
 * was quietly wrong: a DuckDB database with eight tables reported three, the
 * third missing most of its columns. On Snowflake and MySQL this cap is instead
 * a new upper bound where there was none, which is the safer direction.
 *
 * Any new introspection query must go through {@link runIntrospectionSQL}.
 */
export const INTROSPECTION_ROW_LIMIT = 100_000;

/**
 * Run a schema-introspection query with the cap above rather than whatever the
 * driver would default to, and warn when a result lands exactly on the cap,
 * which is the one case where the answer may still be truncated.
 *
 * Both result shapes are handled: drivers return either `{rows}` or a bare
 * array, and checking only the former would make the truncation warning silently
 * dead for the latter.
 */
export async function runIntrospectionSQL(
   malloyConnection: Connection,
   sql: string,
): Promise<Awaited<ReturnType<Connection["runSQL"]>>> {
   const result = await malloyConnection.runSQL(sql, {
      rowLimit: INTROSPECTION_ROW_LIMIT,
   });
   const rowCount = Array.isArray(result)
      ? result.length
      : (result?.rows?.length ?? 0);
   if (rowCount === INTROSPECTION_ROW_LIMIT) {
      logger.warn(
         "Schema introspection hit the row cap; the result may be truncated",
         { rowLimit: INTROSPECTION_ROW_LIMIT },
      );
   }
   return result;
}
