// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the process could not recover from. `/health/liveness` fails on a
 * process-scoped fault, so the pod restarts; a connection-scoped one costs that
 * connection only, and fails just `/health/liveness?strict=true`.
 *
 * A leaf (it imports only the logger) so the DuckDB modules can mark a fault
 * and `health` read it without a cycle.
 */

import { logger } from "./logger";

/** What could not be recovered: too many abandoned instances, a file instance abandoned, a drain that never ended, or a store that could not reopen. */
export type UnrecoverableSource =
   | "abandoned_cap"
   | "file_instance"
   | "drain_overdue"
   | "store";

/** Whose fault it is: the whole process (the store), or a connection a user's query can take down. */
export type UnrecoverableScope = "process" | "connection";

const SCOPES: Record<UnrecoverableSource, UnrecoverableScope> = {
   store: "process",
   file_instance: "connection",
   drain_overdue: "connection",
   abandoned_cap: "connection",
};

const marked = new Set<UnrecoverableSource>();

/** Mark `source` unrecoverable for good. Idempotent per source, and logged once per source, naming the instance that tipped it where one is known. */
export function markUnrecoverable(
   source: UnrecoverableSource,
   instance?: number,
): void {
   if (marked.has(source)) return;
   marked.add(source);
   const scope = SCOPES[source];
   // The source and instance only, never a DuckDB error message, which can quote a value.
   logger.error(
      scope === "process"
         ? "Publisher's own database cannot be recovered; liveness now fails"
         : "A DuckDB connection cannot be recovered; /health/liveness?strict=true now fails",
      { code: "duckdb_instance_unrecoverable", source, scope, instance },
   );
}

/** The widest scope marked: the process once the store is, else a connection once any source is. */
export function unrecoverableScope(): UnrecoverableScope | undefined {
   let scope: UnrecoverableScope | undefined;
   for (const source of marked) {
      if (SCOPES[source] === "process") return "process";
      scope = "connection";
   }
   return scope;
}

export function resetLivenessForTests(): void {
   marked.clear();
}
