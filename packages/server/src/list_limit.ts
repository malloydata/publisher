// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { BadRequestError } from "./errors";
import { parseLimitParam } from "./query_param_utils";

/**
 * A list route's `limit`, or undefined when none was asked for. A value the
 * API spec does not allow (an integer of at least 1) is a 400, never an
 * unbounded list (`?limit=abc`) or an empty one (`?limit=0`).
 */
export function listLimitOf(
   query: Record<string, unknown>,
): number | undefined {
   const parsed = parseLimitParam(query.limit);
   if (!parsed.ok) {
      throw new BadRequestError(
         `Invalid limit value ${JSON.stringify(query.limit)}: expected an integer of at least 1. Fix: ?limit=100.`,
      );
   }
   return parsed.value;
}
