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
 * Whether `message` is db-postgres's schema read finding no columns
 * (`Unable to read schema.`, thrown when `information_schema` returns no
 * rows). Postgres lists there only the tables the connection may read, so a
 * missing table and a missing grant answer alike and cannot be told apart.
 */
export function isPostgresSchemaUnread(message: string): boolean {
   return /\bUnable to read schema\.?$/.test(message.trim());
}

/**
 * Whether `message` is the connection's own login being refused (a bad
 * credential, a role or user that is not there), which says nothing of any
 * table: MySQL's "Access denied for user 'u'@'h'", Postgres's "password
 * authentication failed" and `role "u" does not exist`, SQL Server's "Login
 * failed for user", Snowflake's "Incorrect username or password".
 */
export function isLoginFailure(message: string): boolean {
   return /Access denied for user '[^']*'@|password authentication failed|Login failed for user|role "[^"]*" does not exist|Incorrect username or password/i.test(
      message,
   );
}
