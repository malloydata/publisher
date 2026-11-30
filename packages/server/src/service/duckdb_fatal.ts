// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { driverMessageOf } from "../errors";

/**
 * What a DuckDB INTERNAL or FATAL error looks like. It imports only errors.ts,
 * for the prefix a schema read puts before a driver's text, and errors.ts
 * imports none of its readers, so the lockdown, the hard close and the build
 * session can all read it without closing an import cycle.
 */

/** The two error types that invalidate a DuckDB instance; DuckDB puts the type first, so a quoted value never matches. */
export const DUCKDB_FATAL_ERROR = /^(INTERNAL|FATAL) Error:/;

/** DuckDB's answer to any statement on an instance a fatal error already invalidated: it names the dead instance, never the statement that killed it. */
export const DUCKDB_INVALIDATED_ERROR =
   /^FATAL Error: Failed: database has been invalidated because of a previous fatal error\. The database must be restarted prior to being used again\./;

/** Whether `message`, a driver's own text or a schema read's report of it, is a fatal error that is not the invalidation answer: the statement that killed the instance. */
export function isKillerMessage(message: string): boolean {
   const driverMessage = driverMessageOf(message);
   return (
      DUCKDB_FATAL_ERROR.test(driverMessage) &&
      !DUCKDB_INVALIDATED_ERROR.test(driverMessage)
   );
}

/** The type of an error that matched {@link DUCKDB_FATAL_ERROR}: the only part of its message that is safe to log. */
export function fatalErrorType(error: Error): "INTERNAL" | "FATAL" {
   return error.message.startsWith("INTERNAL") ? "INTERNAL" : "FATAL";
}
