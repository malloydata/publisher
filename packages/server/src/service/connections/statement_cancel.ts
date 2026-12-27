// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Cancelling a running statement when its query's signal aborts.
 *
 * Two pieces of context, each an AsyncLocalStorage:
 *
 * - The statement's signal ({@link withStatementAbort}). A driver call that
 *   takes no `abortSignal` (`fetchSelectSchema`, `manifestTemporaryTable`)
 *   runs inside it, so a driver Publisher patches (DuckDB, in
 *   duckdb_statement_gate.ts) can still interrupt the statement. Kept narrow on
 *   purpose: a caller wraps the one driver call it makes, never a whole
 *   request, so work the call starts for everyone (a connection's setup, a
 *   shared compile) is not cancelled with it. DuckDB's `setup()` runs outside
 *   it for that reason.
 * - The query's cancel record ({@link withCancelRecord}), opened by
 *   query_timeout.ts around one query: whether a driver interrupted its
 *   statement, and how to name the query's dialect when only the run knows it
 *   (a model query). It only records, so work that inherits it cannot be
 *   cancelled by it.
 */

import { AsyncLocalStorage } from "node:async_hooks";
import { QueryCancelledError } from "../../errors";
import { holdQuerySlotUntil } from "../query/query_concurrency";

const statementSignal = new AsyncLocalStorage<AbortSignal>();

/** Run one driver call with `signal` as its statement's cancel signal. */
export function withStatementAbort<T>(
   signal: AbortSignal | undefined,
   fn: () => Promise<T>,
): Promise<T> {
   return signal ? statementSignal.run(signal, fn) : fn();
}

/** The signal a driver call made in this context should be cancelled by, if any. */
export function statementAbortSignal(): AbortSignal | undefined {
   return statementSignal.getStore();
}

/** Run `fn` with no statement signal, so what it starts is never cancelled by the caller's. */
export function outsideStatementAbort<T>(fn: () => T): T {
   return statementSignal.exit(fn);
}

/** What one query's cancellation learned, for publisher_query_cancelled_total. */
export interface CancelRecord {
   /** A driver interrupted the running statement (DuckDB's `interrupt()`). */
   interruptedAtDriver: boolean;
   /** The query's dialect, when the caller could not name it up front. */
   dialect?: () => Promise<string | undefined>;
}

const cancelRecords = new AsyncLocalStorage<CancelRecord>();

/** Run one query with a fresh {@link CancelRecord}, handed to `fn`. */
export function withCancelRecord<T>(
   fn: (record: CancelRecord) => Promise<T>,
): Promise<T> {
   const record: CancelRecord = { interruptedAtDriver: false };
   return cancelRecords.run(record, () => fn(record));
}

/**
 * This query's cancel record, read when its statement starts: the abort that
 * later interrupts it is dispatched from another context (the timer, the
 * response's `close`), where the record is not in scope.
 */
export function currentCancelRecord(): CancelRecord | undefined {
   return cancelRecords.getStore();
}

/** Name how to read this query's dialect, if nobody named it yet. */
export function noteQueryDialect(dialect: () => Promise<string | undefined>) {
   const record = cancelRecords.getStore();
   if (record && !record.dialect) record.dialect = dialect;
}

/**
 * `call`, run with `signal` as its statement's signal and answered when it
 * ends or when `signal` aborts, whichever is first: for a driver call that
 * takes no `abortSignal`, so its caller answers at the deadline or the
 * disconnect even where the driver runs on (DuckDB's is interrupted). The
 * abort rejects with `signal.reason`. The request's query slot and running
 * count stay held until the call itself settles (holdQuerySlotUntil), so the
 * concurrency cap and the memory governor still see work the database is
 * doing after the answer.
 */
export async function raceStatementAbort<T>(
   signal: AbortSignal,
   call: () => Promise<T>,
   /** The connection's dialect, for the warning a slot released at its bound logs. */
   dialect?: string,
): Promise<T> {
   // Aborted before the call starts (a disconnect during the connection
   // lookup): the request's slot may already be released, so a call started
   // now would run on with nothing holding it. Never start it.
   if (signal.aborted) throw signal.reason;
   let onAbort: (() => void) | undefined;
   const aborted = new Promise<never>((_resolve, reject) => {
      onAbort = () => reject(signal.reason);
      if (signal.aborted) onAbort();
      else signal.addEventListener("abort", onAbort, { once: true });
   });
   try {
      const work = withStatementAbort(signal, call);
      holdQuerySlotUntil(work, dialect);
      return await Promise.race([work, aborted]);
   } finally {
      if (onAbort) signal.removeEventListener("abort", onAbort);
   }
}

/** The error a statement cancelled by `signal` answers with, its own failure kept as the cause. */
export function statementCancelled(
   signal: AbortSignal,
   cause?: unknown,
): QueryCancelledError {
   return new QueryCancelledError(
      `Query cancelled: ${cancelReasonText(signal.reason)}`,
      cause === undefined ? undefined : { cause },
   );
}

function cancelReasonText(reason: unknown): string {
   // query_timeout.ts's PUBLISHER_QUERY_TIMEOUT_REASON, a registered symbol,
   // read by its key so this module need not import the timeout's.
   if (reason === Symbol.for("publisher.queryTimeout")) return "query timeout";
   if (reason instanceof Error) return reason.message;
   if (typeof reason === "string") return reason;
   return "aborted";
}
