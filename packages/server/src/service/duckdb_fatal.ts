// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a DuckDB INTERNAL or FATAL error looks like. A leaf with no imports from
 * the server, so the lockdown, the hard close and the build session can all
 * read it without closing an import cycle.
 */

/** The two error types that invalidate a DuckDB instance; DuckDB puts the type first, so a quoted value never matches. */
export const DUCKDB_FATAL_ERROR = /^(INTERNAL|FATAL) Error:/;

/** DuckDB's answer to any statement on an instance a fatal error already invalidated: it names the dead instance, never the statement that killed it. */
export const DUCKDB_INVALIDATED_ERROR =
   /^FATAL Error: Failed: database has been invalidated because of a previous fatal error\. The database must be restarted prior to being used again\./;

/** Whether `message` is a fatal error that is not the invalidation answer: the statement that killed the instance. A DuckDB schema read reports it bare; a Postgres, Databricks or SQL Server table read prefixes its text and never matches, but another database's bare text that starts the same way would. */
export function isKillerMessage(message: string): boolean {
   return (
      DUCKDB_FATAL_ERROR.test(message) &&
      !DUCKDB_INVALIDATED_ERROR.test(message)
   );
}

/** The type of an error that matched {@link DUCKDB_FATAL_ERROR}: the only part of its message that is safe to log. */
export function fatalErrorType(error: Error): "INTERNAL" | "FATAL" {
   return error.message.startsWith("INTERNAL") ? "INTERNAL" : "FATAL";
}

/** What a log may carry of a DuckDB statement's error when it is fatal: its type only. Undefined for any other error, which the caller logs as it did. */
export function fatalLogFields(
   error: unknown,
): { fatalType: "INTERNAL" | "FATAL" } | undefined {
   return error instanceof Error && DUCKDB_FATAL_ERROR.test(error.message)
      ? { fatalType: fatalErrorType(error) }
      : undefined;
}
