// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { lazyCounter, lazyInstrument, publisherMeter } from "./telemetry";

import { getQueryTimeoutMs } from "./config";
import { causeChain } from "./driver_errors";
import { QueryTimeoutError } from "./errors";
import { withSessionScope } from "./service/sessions/scope";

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
 * aborted with {@link PUBLISHER_QUERY_TIMEOUT_REASON} after `timeoutMs`.
 *
 * Contract:
 * - `fn` MUST forward `signal` into the underlying SDK call so the abort
 *   cancels the work rather than just unblocking the awaiter.
 * - `timeoutMs <= 0` opts out (no timer); the signal still carries a client
 *   abort.
 * - A timeout followed by a rejection from `fn` throws
 *   {@link QueryTimeoutError} (504). If `fn` resolves after the timer fired,
 *   the result is returned: a completed query beats a 504 (except a streamed
 *   one, which can't tell a quiet end from an abort cut: see
 *   `streamSqlWithBudget`). The counter ticks
 *   only when a 504 is thrown.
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
   /** The statements' own timeout, for a request that asked for its own. */
   statementTimeoutMs?: number,
): Promise<T> {
   // On every call so the timeout gauge exists before the first 504.
   queryTimeoutGauge();

   const ac = new AbortController();
   const onClientGone = () => ac.abort(clientSignal?.reason);
   if (clientSignal?.aborted) onClientGone();
   else clientSignal?.addEventListener("abort", onClientGone, { once: true });
   const detach = () =>
      clientSignal?.removeEventListener("abort", onClientGone);

   if (timeoutMs <= 0) {
      try {
         return await inQueryScope(ac.signal, fn, statementTimeoutMs);
      } catch (error) {
         // A connection's own statementTimeoutMilliseconds: still a timeout.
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
         detach();
      }
   }

   const reason = PUBLISHER_QUERY_TIMEOUT_REASON;
   let timedOut = false;
   const timer = setTimeout(() => {
      timedOut = true;
      ac.abort(reason);
   }, timeoutMs);
   // Never hold up graceful shutdown for the timer alone.
   timer.unref?.();

   try {
      return await inQueryScope(ac.signal, fn, statementTimeoutMs);
   } catch (error) {
      if (timedOut) {
         // Tick before throwing: the MCP tool turns errors into content
         // payloads. The `timeout_ms` label separates "the env var was
         // lowered" from "queries got slower".
         queryTimeoutCounter().add(1, { timeout_ms: timeoutLabel(timeoutMs) });
         throw new QueryTimeoutError(
            `Query exceeded PUBLISHER_QUERY_TIMEOUT_MS (${timeoutMs}ms) and was aborted. Refine the query (add a more selective WHERE, lower LIMIT, or simplify joins) or raise the timeout.`,
         );
      }
      // The database's own statement timeout (sessions.queryStatementTimeoutMs,
      // set under this one so the database cancels first) is a timeout too:
      // 504, as every other timeout, not the 400 a query's error answers.
      if (isDatabaseStatementTimeout(error)) {
         queryTimeoutCounter().add(1, { timeout_ms: timeoutLabel(timeoutMs) });
         throw new QueryTimeoutError(
            `Query exceeded the database's statement timeout and was cancelled there. Refine the query (add a more selective WHERE, lower LIMIT, or simplify joins), or ask for a longer timeoutMs.`,
         );
      }
      throw error;
   } finally {
      clearTimeout(timer);
      detach();
   }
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
      if (/canceling statement due to statement timeout/i.test(message)) {
         return true;
      }
      if (code === "57014" && /statement timeout/i.test(message)) return true;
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
 * `AbortSignal.reason` when a publisher-issued query timeout fires, so code
 * holding the signal can tell it from a client cancel or driver abort without
 * matching error messages.
 */
export const PUBLISHER_QUERY_TIMEOUT_REASON = Symbol.for(
   "publisher.queryTimeout",
);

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
