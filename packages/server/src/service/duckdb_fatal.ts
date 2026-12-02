// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a DuckDB INTERNAL or FATAL error looks like. A leaf (its one import is a
 * leaf too), so the lockdown, the hard close and the build session can all
 * read it without closing an import cycle.
 */

import { AsyncLocalStorage } from "async_hooks";
import { causeChain } from "../driver_errors";

/** The two error types that invalidate a DuckDB instance; DuckDB puts the type first, so a quoted value never matches. */
export const DUCKDB_FATAL_ERROR = /^(INTERNAL|FATAL) Error:/;

/** DuckDB's answer to any statement on an instance a fatal error already invalidated: it names the dead instance, never the statement that killed it. */
export const DUCKDB_INVALIDATED_ERROR =
   /^FATAL Error: Failed: database has been invalidated because of a previous fatal error\. The database must be restarted prior to being used again\./;

/** Whether `message` is fatal text that is not the invalidation answer: what the statement that killed the instance says, though DuckDB can survive it (the caller probes), and it is all the package-load worker sees. A DuckDB schema read reports it bare; a Postgres, Databricks or SQL Server table read prefixes its text and never matches, but another database's bare text that starts the same way would. */
export function isKillerMessage(message: string): boolean {
   return (
      DUCKDB_FATAL_ERROR.test(message) &&
      !DUCKDB_INVALIDATED_ERROR.test(message)
   );
}

/** Errors a statement raised that killed their instance, as the hard close returned them. */
const killers = new WeakSet<Error>();

/** The step being watched in this async context, and the first killer a statement it ran raised. */
const watchedSteps = new AsyncLocalStorage<{ killer?: Error }>();

/** Mark `error` as the statement that killed its instance. */
export function markDuckDBKiller(error: Error): void {
   killers.add(error);
   const step = watchedSteps.getStore();
   if (step) step.killer ??= error;
}

/** Run `step`, and name the killer of any statement it ran, even one the step swallowed: a statement another request ran never reaches it, since the watch follows the step's own async context. */
export function watchDuckDBKillers<T>(step: () => Promise<T>): {
   done: Promise<T>;
   killer: () => Error | undefined;
} {
   const seen: { killer?: Error } = {};
   return { done: watchedSteps.run(seen, step), killer: () => seen.killer };
}

/** The error in `error`'s `cause` chain that killed a DuckDB instance, if any: a step that wraps the killer keeps it as its cause. */
export function duckDBKillerOf(error: unknown): Error | undefined {
   for (const at of causeChain(error)) if (killers.has(at)) return at;
   return undefined;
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

/** The fields a log carries of a failed DuckDB statement: its fatal type only when it is fatal, else its message through `redact`. */
export function errorLogFields(
   error: unknown,
   redact: (message: string) => string = (message) => message,
): { fatalType: "INTERNAL" | "FATAL" } | { error: string } {
   return (
      fatalLogFields(error) ?? {
         error: redact(error instanceof Error ? error.message : String(error)),
      }
   );
}
