// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What every origin's exact read (an `ExtractOriginRead`) shares about its
 * checks: the check and witness columns it adds, named by position (an
 * identifier cut at its dialect's limit could otherwise meet another's), a
 * check's flag on the one row the build reads back, and the
 * `extract-precision-lost` finding a flagged check fails the build with.
 */

import type { components } from "../../../api";
import type { PlannedExtract } from "../domain/extract_generation";
import { extractTargetFormOf } from "../domain/extract_generation";

type ExtractFinding = components["schemas"]["ExtractFinding"];

/** BIGINT's range, as SQL literals. */
export const BIGINT_MIN = "-9223372036854775808";
export const BIGINT_MAX = "9223372036854775807";

/** The `i`th check (or witness) column of kind `kind`: `__publisher_<kind>_<i>`. */
export const checkColumn = (kind: string, i: number) =>
   `__publisher_${kind}_${i}`;

/**
 * Whether a check read back as `value` flagged a row: it is 0 on a flagged
 * row. A check's least value over no rows is NULL, which flags nothing.
 */
export function lostAt(value: unknown): boolean {
   return value !== null && value !== undefined && Number(value) === 0;
}

/**
 * The `extract-precision-lost` finding for `column` of `planned`, which
 * holds `value` at its origin: its message is `<label>.<column> holds
 * <value> on <origin>, <what>`. Its location names the column unless
 * `locateColumn` is false, and `fix`, when given, is a confirmed edit of
 * the column's query expression.
 */
export function precisionLost(
   planned: PlannedExtract,
   lost: {
      column: string;
      value: unknown;
      what: string;
      why: string;
      locateColumn?: boolean;
      fix?: { note: string; expression: string };
   },
): ExtractFinding {
   const label = planned.label ?? planned.queryName;
   const target = extractTargetFormOf(planned);
   return {
      code: "extract-precision-lost",
      severity: "error",
      location: {
         file: planned.modelPath,
         line: planned.line,
         ...target,
         ...(lost.locateColumn === false ? {} : { column: lost.column }),
      },
      message: `${label}.${lost.column} holds ${String(lost.value)} on ${planned.originConnection}, ${lost.what}`,
      why: lost.why,
      fix: lost.fix
         ? [
              {
                 requiresConfirmation: true,
                 note: lost.fix.note,
                 edits: [
                    {
                       kind: "set_query_column",
                       ...target,
                       column: lost.column,
                       expression: lost.fix.expression,
                    },
                 ],
              },
           ]
         : [],
   };
}
