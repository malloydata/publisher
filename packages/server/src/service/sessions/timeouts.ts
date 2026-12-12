// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The longest `statement_timeout` Postgres accepts, in ms (its int limit). */
export const MAX_STATEMENT_TIMEOUT_MS = 2_147_483_647;

/**
 * How long a query's statement may run on the database, given how long the
 * query may take (`query.timeoutMs`, or a request's own `timeoutMs`): 30 s
 * less, so the database cancels the statement first and the caller gets the
 * database's classified error rather than the route's bare timeout. Under
 * 60 s it keeps half instead (30 s less would leave too little), and never
 * less than 1 s, or the whole timeout when that is shorter. 0 (no timeout)
 * gives 0 (none). Never more than Postgres accepts.
 */
export function statementTimeoutFor(queryTimeoutMs: number): number {
   if (queryTimeoutMs <= 0) return 0;
   const margin = Math.min(30_000, Math.floor(queryTimeoutMs / 2));
   return Math.min(
      MAX_STATEMENT_TIMEOUT_MS,
      queryTimeoutMs,
      Math.max(1_000, queryTimeoutMs - margin),
   );
}
