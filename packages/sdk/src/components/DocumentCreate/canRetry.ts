// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The HTTP status a failed request answered with, or undefined when it got no
 * response (a network error, a timeout, an aborted request). Read from an
 * axios error's `response.status`, else a `status` on the error itself, which
 * `useQueryWithApiError` sets and axios has set since 1.7. Here, not in a
 * module of its own, because the `text` entry re-exports this file and it
 * must import nothing.
 */
export function requestStatus(error: unknown): number | undefined {
   const failure = error as
      | { response?: { status?: unknown }; status?: unknown }
      | null
      | undefined;
   const status = failure?.response?.status ?? failure?.status;
   return typeof status === "number" ? status : undefined;
}

/** Statuses a second attempt cannot change: not signed in, not allowed, not there. */
const FINAL_STATUSES = new Set([401, 403, 404]);

/**
 * Whether asking again can succeed after a request failed with `error`: not
 * after a 401, 403 or 404; yes after any other status or no response at all.
 * The status is read by {@link requestStatus}.
 */
export function canRetryRequest(error: unknown): boolean {
   const status = requestStatus(error);
   return status === undefined || !FINAL_STATUSES.has(status);
}
