// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { lazyCounter, lazyInstrument, publisherMeter } from "../../telemetry";

import { getQueryTimeoutMs } from "../../config";
import { causeChain } from "../../driver_errors";
import { QueryCancelledError, QueryTimeoutError } from "../../errors";
import { logger } from "../../logger";
import {
   type CancelRecord,
   withCancelRecord,
} from "../connections/statement_cancel";
import { withSessionScope } from "../sessions/scope";

/**
 * `fn` with `signal` as its session scope's, so a statement it runs on a
 * brokered session (Postgres) is cancelled on the database when the query
 * times out or its client goes away, not only stopped being waited on.
 */
function inQueryScope<T>(
   signal: AbortSignal,
   fn: (signal: AbortSignal) => Promise<T>,
   statementTimeoutMs: number | undefined,
): Promise<T> {
   return withSessionScope(
      {
         signal,
         ...(statementTimeoutMs !== undefined ? { statementTimeoutMs } : {}),
      },
      () => fn(signal),
   );
}

const queryTimeoutCounter = lazyCounter(
   "publisher_query_timeout_total",
   "Queries aborted because PUBLISHER_QUERY_TIMEOUT_MS elapsed before the underlying SDK call completed",
);

const queryCancelledCounter = lazyCounter(
   "publisher_query_cancelled_total",
   "Queries cancelled because the client went away or PUBLISHER_QUERY_TIMEOUT_MS elapsed. cancelled_at_driver=true means the driver supports cancel and was asked to stop the statement, not that the database confirmed it stopped",
);

/** Where a cancelled query came in, for publisher_query_cancelled_total. */
export type CancelSurface = "model" | "connection_sql" | "mcp";

/**
 * Dialects whose Malloy driver cancels its running statement when the
 * `abortSignal` it was given aborts. Labelling one `cancelled_at_driver=true`
 * says the cancel was asked for, not that it took effect: no driver reports
 * that, and an exact count needs a per-driver hook in `@malloydata/db-*`.
 * DuckDB is not listed: Publisher interrupts it itself
 * (duckdb_statement_gate.ts) and says so per query.
 * Postgres, MySQL and Trino ignore the signal today; Postgres gains a cancel
 * with the session broker (#2461), the others need it upstream.
 */
const DRIVER_CANCELS_ON_ABORT: ReadonlySet<string> = new Set([
   "snowflake",
   "standardsql",
   "databricks",
   "sqlserver",
]);

/** What publisher_query_cancelled_total labels a query with, should it be cancelled. */
export interface CancelLabels {
   surface: CancelSurface;
   /** The query's dialect; a model query's is learned while it runs. */
   dialect?: string;
   /** Whether `fn` hands its signal to the driver as `abortSignal`. */
   signalReachesDriver: boolean;
}

/**
 * The configured timeout, for dashboards to plot against actual query
 * durations. Read per scrape so an env-var change shows immediately.
 */
const queryTimeoutGauge = lazyInstrument(() => {
   const gauge = publisherMeter().createObservableGauge(
      "publisher_query_timeout_ms",
      {
         description:
            "Current effective PUBLISHER_QUERY_TIMEOUT_MS (0 = disabled)",
         unit: "ms",
      },
   );
   gauge.addCallback((observation) => {
      try {
         observation.observe(getQueryTimeoutMs());
      } catch {
         // A misconfigured env var fails the next request, not the scrape;
         // -1 makes it visible.
         observation.observe(-1);
      }
   });
   return gauge;
});

/**
 * Per-query wall-clock guard. Hands `fn` an {@link AbortSignal} that is
 * aborted with {@link PUBLISHER_QUERY_TIMEOUT_REASON} after `timeoutMs`, or
 * with the client's reason when `clientSignal` aborts.
 *
 * Contract:
 * - `fn` MUST forward `signal` into the underlying SDK call so the abort
 *   cancels the work rather than just unblocking the awaiter.
 * - `timeoutMs <= 0` opts out (no timer); the signal still carries a client
 *   abort.
 * - Once the timer fired, the answer is {@link QueryTimeoutError} (504),
 *   whether `fn` then rejects or resolves: a driver that ignores the signal
 *   and finishes late is not answered with a late 200.
 * - Once the client went away, the answer is {@link QueryCancelledError}
 *   (499), which nobody reads.
 * - Either one ticks publisher_query_cancelled_total when `labels` is given;
 *   a 504 also ticks publisher_query_timeout_total.
 * - Postgres cancelling a statement for its own statement timeout
 *   (SQLSTATE 57014) is a {@link QueryTimeoutError} (504) too.
 * - Any other error is re-thrown unmodified.
 */
export async function runWithQueryTimeout<T>(
   fn: (signal: AbortSignal) => Promise<T>,
   timeoutMs: number,
   /**
    * Aborted when the HTTP client disconnects. Forwarded to `fn`'s signal so
    * an unread query is cancelled at the driver rather than left running
    * after its concurrency slot is released on `close`.
    */
   clientSignal?: AbortSignal,
   labels?: CancelLabels,
   /** The statements' own timeout, for a request that asked for its own. */
   statementTimeoutMs?: number,
): Promise<T> {
   // On every call so the timeout gauge exists before the first 504.
   queryTimeoutGauge();

   const ac = new AbortController();
   const onClientGone = () => ac.abort(clientSignal?.reason);
   if (clientSignal?.aborted) onClientGone();
   else clientSignal?.addEventListener("abort", onClientGone, { once: true });

   let timedOut = false;
   const timer =
      timeoutMs > 0
         ? setTimeout(() => {
              // A client that already left is the reason, not the timer.
              if (ac.signal.aborted) return;
              timedOut = true;
              ac.abort(PUBLISHER_QUERY_TIMEOUT_REASON);
           }, timeoutMs)
         : undefined;
   // Never hold up graceful shutdown for the timer alone.
   timer?.unref?.();

   return withCancelRecord(async (record) => {
      /** The answer for a query its signal aborted, counted; undefined when it did not. */
      const cancelled = (cause?: unknown): Error | undefined => {
         if (!ac.signal.aborted) return undefined;
         countCancelled(timedOut ? "timeout" : "client", labels, record);
         if (timedOut) {
            // Tick before throwing: the MCP tool turns errors into content
            // payloads. The `timeout_ms` label separates "the env var was
            // lowered" from "queries got slower".
            queryTimeoutCounter().add(1, {
               timeout_ms: timeoutLabel(timeoutMs),
            });
            return new QueryTimeoutError(
               `Query exceeded PUBLISHER_QUERY_TIMEOUT_MS (${timeoutMs}ms) and was aborted. Refine the query (add a more selective WHERE, lower LIMIT, or simplify joins) or raise the timeout.`,
            );
         }
         if (cause instanceof QueryCancelledError) return cause;
         return new QueryCancelledError(
            `Query cancelled: ${reasonText(ac.signal.reason)}`,
            cause === undefined ? undefined : { cause },
         );
      };
      let result: T;
      try {
         result = await inQueryScope(ac.signal, fn, statementTimeoutMs);
      } catch (error) {
         const answer = cancelled(error);
         if (answer) throw answer;
         // The database's own statement timeout (sessions.queryStatementTimeoutMs,
         // set under this one so the database cancels first) is a timeout too:
         // 504, as every other timeout, not the 400 a query's error answers.
         if (isDatabaseStatementTimeout(error)) {
            queryTimeoutCounter().add(1, {
               timeout_ms: timeoutLabel(timeoutMs),
            });
            throw new QueryTimeoutError(
               `Query exceeded the database's statement timeout and was cancelled there. Refine the query (add a more selective WHERE, lower LIMIT, or simplify joins), or ask for a longer timeoutMs.`,
            );
         }
         throw error;
      } finally {
         clearTimeout(timer);
         clientSignal?.removeEventListener("abort", onClientGone);
      }
      const late = cancelled();
      if (late) throw late;
      return result;
   });
}

/**
 * Whether `error`, or one it wraps, is the database's statement timeout
 * ending a statement: Postgres's SQLSTATE 57014 with that reason (a cancel
 * request shares the code and says "user request"), or SQL Server's
 * `ETIMEOUT` on a request (the wall-clock deadline the session broker keeps
 * on a statement, or tedious's own request timeout, which say "Request
 * failed to complete"), never the `ETIMEOUT` of a login, which is a server
 * that could not be reached.
 */
export function isDatabaseStatementTimeout(error: unknown): boolean {
   for (const e of causeChain(error)) {
      const code = (e as { code?: unknown }).code;
      const message = e instanceof Error ? e.message : String(e);
      // The database's own error, by its code: a message that only quotes
      // the phrase (a column named for it) is not one.
      if (
         code === "57014" &&
         /^canceling statement due to statement timeout/i.test(message)
      ) {
         return true;
      }
      // SQL Server's: a request ended at its deadline, by its code and
      // tedious's own wording (a login's ETIMEOUT says otherwise).
      if (
         code === "ETIMEOUT" &&
         /^Timeout: Request failed to complete in/.test(message)
      ) {
         return true;
      }
   }
   return false;
}

/**
 * The `timeout_ms` label: the server's configured timeout, or `request` for
 * one a request asked for, so a caller's chosen milliseconds never become
 * a series of their own.
 */
function timeoutLabel(timeoutMs: number): number | string {
   try {
      return timeoutMs === getQueryTimeoutMs() ? timeoutMs : "request";
   } catch {
      return "request";
   }
}

function reasonText(reason: unknown): string {
   if (reason instanceof Error) return reason.message;
   if (typeof reason === "string") return reason;
   return "aborted";
}

/** Tick publisher_query_cancelled_total for one cancelled query; never throws. */
function countCancelled(
   reason: "timeout" | "client",
   labels: CancelLabels | undefined,
   record: CancelRecord,
): void {
   if (!labels) return;
   const tick = (dialect: string | undefined) => {
      const known = dialect ?? "unknown";
      queryCancelledCounter().add(1, {
         reason,
         surface: labels.surface,
         dialect: known,
         cancelled_at_driver: String(
            record.interruptedAtDriver ||
               (labels.signalReachesDriver &&
                  DRIVER_CANCELS_ON_ABORT.has(known)),
         ),
      });
   };
   if (labels.dialect !== undefined || !record.dialect) {
      tick(labels.dialect);
      return;
   }
   // A model query's dialect is known to its compiled query; read it off the
   // answer's path, which does not wait for it.
   void record.dialect().then(tick, (error: unknown) => {
      logger.debug("Cancelled query's dialect unread", { error });
      tick(undefined);
   });
}

/**
 * `AbortSignal.reason` when a publisher-issued query timeout fires, so code
 * holding the signal can tell it from a client cancel or driver abort without
 * matching error messages.
 */
export const PUBLISHER_QUERY_TIMEOUT_REASON = Symbol.for(
   "publisher.queryTimeout",
);
