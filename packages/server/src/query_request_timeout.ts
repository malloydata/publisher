// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A query request's own `timeoutMs`, checked against `query.maxTimeoutMs`. */

import { BadRequestError } from "./errors";
import { settings } from "./settings";

/**
 * The `timeoutMs` a query request asks for, or undefined when it asks for
 * none (`query.timeoutMs` then applies). Refused with a 400 naming the cap
 * when it is not a whole number of milliseconds of at least 1, or when it
 * is over `query.maxTimeoutMs` (0 there sets no cap).
 */
export function requestTimeoutMs(raw: unknown): number | undefined {
   if (raw === undefined || raw === null) return undefined;
   const max = settings.get("query.maxTimeoutMs");
   if (typeof raw !== "number" || !Number.isInteger(raw) || raw < 1) {
      throw new BadRequestError(
         `timeoutMs must be a whole number of milliseconds, at least 1${max > 0 ? `, and at most ${max} (query.maxTimeoutMs)` : ""}; got ${JSON.stringify(raw)}.`,
      );
   }
   if (max > 0 && raw > max) {
      throw new BadRequestError(
         `timeoutMs ${raw} is over this server's cap of ${max} ms (query.maxTimeoutMs, PUBLISHER_QUERY_MAX_TIMEOUT_MS). Ask for at most ${max}, or ask the operator to raise the cap.`,
      );
   }
   return raw;
}
