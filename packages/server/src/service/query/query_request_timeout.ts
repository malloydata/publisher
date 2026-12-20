// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A query request's own `timeoutMs`, checked against `query.maxTimeoutMs`. */

import { BadRequestError } from "../../errors";
import { settings } from "../../settings";

/** The longest timer the runtime keeps (2^31 − 1 ms): a longer one fires at once. */
export const MAX_REQUEST_TIMEOUT_MS = 2_147_483_647;

/**
 * The `timeoutMs` a query request asks for, or undefined when it asks for
 * none (`query.timeoutMs` then applies). Refused with a 400 naming the cap
 * when it is not a whole number of milliseconds of at least 1, or when it
 * is over `query.maxTimeoutMs` (0 there sets no cap), or over the longest
 * timer the runtime keeps.
 */
export function requestTimeoutMs(raw: unknown): number | undefined {
   if (raw === undefined) return undefined;
   const max = settings.get("query.maxTimeoutMs");
   // A cap derived from a query.timeoutMs past the longest timer (its
   // default) is still held to that timer.
   const most = Math.min(
      max > 0 ? max : MAX_REQUEST_TIMEOUT_MS,
      MAX_REQUEST_TIMEOUT_MS,
   );
   if (
      typeof raw !== "number" ||
      !Number.isInteger(raw) ||
      raw < 1 ||
      raw > MAX_REQUEST_TIMEOUT_MS
   ) {
      throw new BadRequestError(
         `timeoutMs must be a whole number of milliseconds, at least 1, and at most ${most}${max > 0 ? " (query.maxTimeoutMs)" : ""}; got ${JSON.stringify(raw)}.`,
      );
   }
   if (max > 0 && raw > max) {
      throw new BadRequestError(
         `timeoutMs ${raw} is over this server's cap of ${max} ms (query.maxTimeoutMs, PUBLISHER_QUERY_MAX_TIMEOUT_MS). Ask for at most ${max}, or ask the operator to raise the cap.`,
      );
   }
   return raw;
}
