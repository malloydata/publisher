// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { BadRequestError } from "../../errors";

/** An environment's `tableMoves` as a request or the config file gives it. Undefined: it does not. */
export function requestedTableMoves(
   value: unknown,
): "refuse" | "follow" | undefined {
   if (value === undefined || value === "refuse" || value === "follow") {
      return value;
   }
   throw new BadRequestError('`tableMoves` must be "refuse" or "follow".');
}
