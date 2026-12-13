// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a warehouse's error says of a relation: that it is not there, or that
 * the read is not permitted. One classifier for every site that asks, so the
 * dialects' spellings never drift apart between them.
 */

/** `err`'s message; this module imports nothing, so any layer may use it. */
function errMessage(err: unknown): string {
   return err instanceof Error ? err.message : String(err);
}

/**
 * Whether a statement failed because the table it names does not exist.
 * Liberal by design: it also matches a missing schema or catalog, and
 * Snowflake's "does not exist or not authorized". A build's swap reads it as
 * "nothing there" only where being wrong makes a later rename fail, never a
 * table be dropped; the binding check reads a schema read's failure with it,
 * where nothing else can fail that way.
 */
export function isTableNotFound(err: unknown): boolean {
   const code = (err as { code?: unknown } | null)?.code;
   // Postgres's undefined_table; MySQL's ER_NO_SUCH_TABLE.
   if (code === "42P01" || code === "ER_NO_SUCH_TABLE" || code === 1146) {
      return true;
   }
   return /does not exist|doesn't exist|not found|cannot be found|no such table|invalid object name|TABLE_OR_VIEW_NOT_FOUND/i.test(
      errMessage(err),
   );
}

/**
 * Whether `message` says the read was not permitted: a grant the connection
 * lacks, in each warehouse's words. Read after {@link
 * isConnectionLevelFailure}, which a refused login also matches.
 */
export function isPermissionDenied(message: string): boolean {
   return /permission denied|access denied|insufficient privileges|command denied|permission was denied|PERMISSION_DENIED|INSUFFICIENT_PERMISSIONS/i.test(
      message,
   );
}

/**
 * Whether a DuckDB describe failed because the relation it names does not
 * exist ("Catalog Error: Table with name t does not exist!"). Narrow on
 * purpose: unlike {@link isTableNotFound} it never reads "not found", so an
 * extension that failed to load or an HTTP "(Not Found)" from a remote file
 * stays a failed read, retried, never a table that is gone.
 */
export function isDuckDBRelationMissing(err: unknown): boolean {
   return /\bdoes not exist\b/i.test(errMessage(err));
}

/**
 * Whether `message` is db-postgres's schema read finding no columns
 * (`Unable to read schema.`, thrown when `information_schema` returns no
 * rows). Postgres lists there only the tables the connection may read, so a
 * missing table and a missing grant answer alike and cannot be told apart.
 */
export function isPostgresSchemaUnread(message: string): boolean {
   return /\bUnable to read schema\.?$/.test(message.trim());
}

/**
 * Whether `message` is a failure of the connection as a whole, which says
 * nothing of any one table: its login refused (MySQL's "Access denied for
 * user 'u'@'h'", Postgres's "password authentication failed" and
 * `role "u" does not exist`, SQL Server's "Login failed for user",
 * Snowflake's "Incorrect username or password"), its database gone or its
 * CONNECT revoked (Postgres's `database "x" does not exist` and "permission
 * denied for database x"), its role, database or warehouse not there or not
 * granted (Snowflake's "Role 'R' specified in the connect string does not
 * exist or not authorized." and "The requested database|warehouse does not
 * exist or not authorized.", anchored so a table's "Table 'T' does not exist
 * or not authorized." still refuses), or its SQL warehouse not usable
 * (Databricks's PERMISSION_DENIED for CAN_USE on a warehouse).
 */
export function isConnectionLevelFailure(message: string): boolean {
   return CONNECTION_LEVEL.some((re) => re.test(message));
}

const CONNECTION_LEVEL: readonly RegExp[] = [
   /Access denied for user '[^']*'@/i,
   /password authentication failed/i,
   /Login failed for user/i,
   /role "[^"]*" does not exist/i,
   /Incorrect username or password/i,
   /database "[^"]*" does not exist/i,
   /permission denied for database\b/i,
   /specified in the connect string does not exist or not authorized/i,
   /The requested (database|warehouse) does not exist or not authorized/i,
   /PERMISSION_DENIED\b[\s\S]*\bCAN_USE\b[\s\S]*\bwarehouse\b/i,
];

/**
 * Whether a query failed because a table or column it read is not there,
 * strictly: each warehouse's own missing-relation and missing-column forms,
 * never a binder or catalog error of the query's own making (a function that
 * does not exist or does not take its arguments). What starts a query's
 * input re-check.
 */
export function isMissingRelation(err: unknown): boolean {
   const code = (err as { code?: unknown } | null)?.code;
   // Postgres undefined_table and undefined_column; MySQL's no such table
   // and bad field.
   if (
      code === "42P01" ||
      code === "42703" ||
      code === "ER_NO_SUCH_TABLE" ||
      code === "ER_BAD_FIELD_ERROR" ||
      code === 1146 ||
      code === 1054
   ) {
      return true;
   }
   return MISSING_RELATION.some((re) => re.test(errMessage(err)));
}

const MISSING_RELATION: readonly RegExp[] = [
   // DuckDB
   /Binder Error: (Referenced column|Table)/,
   /Catalog Error: Table with name .* does not exist/,
   // Postgres
   /\b(column|relation) "[^"]+" does not exist/,
   // BigQuery
   /Unrecognized name:|Not found: (Table|Dataset)/,
   // Snowflake
   /invalid identifier|does not exist or not authorized/i,
   // MySQL, SQLite
   /\bUnknown column\b|\bTable '[^']+' doesn't exist|\bno such (table|column)\b/i,
   // SQL Server
   /Invalid (object|column) name/i,
   // Databricks
   /TABLE_OR_VIEW_NOT_FOUND|UNRESOLVED_COLUMN/,
   // Trino
   /\bTable '[^']+' does not exist|\bColumn '[^']+' cannot be resolved/,
];
