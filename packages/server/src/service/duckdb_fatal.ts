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

/** A watched step: the first killer that claimed it, and who to tell at that moment. */
export interface WatchedStep {
   killer?: Error;
   onKiller?: (killer: Error) => void;
}

/** The step being watched in this async context. */
const watchedSteps = new AsyncLocalStorage<WatchedStep>();

/** What a killer's message says in place of DuckDB's text, which can quote a value or a server path. */
const KILLER_WORDS =
   "this statement crashed its DuckDB instance and its text is withheld; do not resend it unchanged.";

/** Mark `error` as the statement that killed its instance, and replace its message (and the copy in its stack) with fixed words that keep the `INTERNAL Error:` or `FATAL Error:` prefix every reader keys on. */
export function markDuckDBKiller(error: Error): void {
   killers.add(error);
   if (!isKillerMessage(error.message)) return;
   const original = error.message;
   const fixed = `${fatalErrorType(error)} Error: ${KILLER_WORDS}`;
   error.message = fixed;
   if (error.stack) error.stack = error.stack.replace(original, () => fixed);
}

/**
 * The fixed words to record for `error` when it, or an error in its `cause`
 * chain, is a DuckDB INTERNAL or FATAL error, at the top of its message or
 * wrapped after other text (a query error, a worker's plan error naming its
 * model), or undefined for any other. For
 * a reader that records an error's text without the hard close having marked
 * it ({@link markDuckDBKiller}): a materialization build session runs with
 * invalidation off, so its instance survives the error, is never marked, and
 * DuckDB's text, which can quote a value or a server path, would be kept as
 * written (#2379). The invalidation answer is DuckDB's fixed text and stays.
 * A query that crashed no instance gets here too, and so does one that ran on
 * an instance that survived.
 */
export function withheldFatalMessage(error: unknown): string | undefined {
   for (const at of causeChain(error)) {
      const fatal = wrappedFatalAt(at.message);
      if (fatal) return `${fatal.type} Error: ${KILLER_WORDS}`;
   }
   return undefined;
}

/** Where fatal text that is not the invalidation answer starts: at the top, or wrapped after a non-word character (`Invalid SQL, INTERNAL Error: …`, `a.malloy: FATAL Error: …`). Unanchored, so a quoted `FATAL Error:` matches too: that only withholds more. */
const WRAPPED_FATAL = /(?<![A-Za-z0-9_])(INTERNAL|FATAL) Error:/g;

function wrappedFatalAt(
   text: string,
): { at: number; type: "INTERNAL" | "FATAL" } | undefined {
   for (const match of text.matchAll(WRAPPED_FATAL)) {
      if (DUCKDB_INVALIDATED_ERROR.test(text.slice(match.index))) continue;
      return { at: match.index, type: match[1] as "INTERNAL" | "FATAL" };
   }
   return undefined;
}

/**
 * `text` with each DuckDB INTERNAL or FATAL segment replaced by the fixed
 * words a build records, or undefined when it holds none. For a reader that
 * has only text, not the error: a load error kept for `/status`, or a compile
 * diagnostic, whose message wraps the driver's text after its own
 * (`Invalid SQL, `, a model path). What precedes a segment is the reader's
 * own and stays. DuckDB's text runs over several lines (an INTERNAL error
 * carries a stack trace, whose frames can name server paths), not always
 * indented, so a segment runs to the end of `text` unless Malloy's list of
 * compile problems goes on after it: then it ends where Malloy's next
 * problem starts (`line N: `, or `FILE: ` for another file, as
 * `prettyErrors` writes them), and the problems after it stay.
 */
export function withheldFatalText(text: string): string | undefined {
   let out = "";
   let from = 0;
   for (;;) {
      const fatal = wrappedFatalAt(text.slice(from));
      if (!fatal) break;
      const start = from + fatal.at;
      out += `${text.slice(from, start)}${fatal.type} Error: ${KILLER_WORDS}`;
      const end = nextProblemAt(text, start);
      if (end === undefined) return out;
      from = end;
   }
   return from === 0 ? undefined : out + text.slice(from);
}

/** Where Malloy's next compile problem starts after `start` in a `MalloyError` message (`Error(s) compiling model:` then `prettyErrors`), if one does. */
function nextProblemAt(text: string, start: number): number | undefined {
   const boundary = /\n(?=line \d+: |FILE: )/g;
   boundary.lastIndex = start;
   return boundary.exec(text)?.index;
}

/** Run `step`, and name the killer that claimed it ({@link claimStepKiller}), even one the step swallowed: a statement another request ran never reaches it, since the watch follows the step's own async context. `onKiller` runs once, at the instance's death, so a caller can latch the crash while concurrent lookups are still waiting. */
export function watchDuckDBKillers<T>(
   step: () => Promise<T>,
   onKiller?: (killer: Error) => void,
): {
   done: Promise<T>;
   killer: () => Error | undefined;
} {
   const seen: WatchedStep = { onKiller };
   return { done: watchedSteps.run(seen, step), killer: () => seen.killer };
}

/** The step watched in this async context, if any: a statement captures it where it runs, so its death can be claimed from another context. */
export function currentWatchedStep(): WatchedStep | undefined {
   return watchedSteps.getStore();
}

/** Claim the death `error` caused for `step`, and tell its watch once: false when no step ran the statement or the text is a sibling's invalidation answer. Only the marking of a death claims, so a killer that reaches a step after another statement killed the instance claims nothing. */
export function claimStepKiller(
   step: WatchedStep | undefined,
   error: Error,
): boolean {
   if (!step || !isKillerMessage(error.message)) return false;
   if (!step.killer) {
      step.killer = error;
      step.onKiller?.(error);
   }
   return true;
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
export function duckDBErrorLogFields(
   error: unknown,
   redact: (message: string) => string = (message) => message,
): { fatalType: "INTERNAL" | "FATAL" } | { error: string } {
   return (
      fatalLogFields(error) ?? {
         error: redact(error instanceof Error ? error.message : String(error)),
      }
   );
}
