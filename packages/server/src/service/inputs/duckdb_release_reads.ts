// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The inputs DuckDB 2.0 may read as another type than the DuckDB 1.x a
 * contract was captured on (docs/inputs.md, §4, "After each load"): held until
 * a check has read them, and never built from while that check refuses them.
 *
 * DuckDB guesses a CSV's and a JSON file's types from its values, and the
 * contract holds no value, so what may change is said by the kind of file and
 * the recorded type. Compared on 1.5.5 and 2.0.1:
 * - JSON: a `TIMESTAMP` or text may be a time with a zone.
 * - CSV: text may be a time with a zone and no seconds; a `DOUBLE` may be an
 *   integer past `BIGINT`.
 * - Parquet: the file names its types; only a `UNION`'s record differs.
 * - Excel: nothing differs.
 * - SQL literals: `x'00'`, `row(1, 2)` and integers of 39 digits or more.
 * - SQL calls: `avg()` of a date, `date_part()` of a part not written out,
 *   and what 1.x read as a record with no names (`(1, 2)`, `list_zip()`).
 * - A name: a table, or a view or table that `setupSQL` or an attached
 *   database makes of a file of any kind. The contract does not say which.
 * Any other file was not compared, so each of its columns may change.
 */

import { awaitsCheck, ownRefusalOf, type InputVerdict } from "./verdict";

/**
 * The refusals in `verdicts` no build may read past: every one this server's
 * own check reached, whatever a host's record says over it (docs/inputs.md,
 * §5). Not an extract's target (`extractTargets`, by `inputKey`) that
 * only drifted, since the same run may be about to build it again: one
 * still held, or with a column as a type DuckDB 2.0 itself makes of the
 * recorded one, stops a build there too.
 */
export function refusedToBuilds(
   verdicts: ReadonlyMap<string, InputVerdict>,
   extractTargets: ReadonlySet<string> = new Set(),
): Map<string, InputVerdict> {
   const refused = new Map<string, InputVerdict>();
   for (const [key, verdict] of verdicts) {
      const own = ownRefusalOf(verdict);
      if (
         own &&
         (!extractTargets.has(key) ||
            awaitsCheck(own) ||
            own.findings.some((f) => f.detail?.retypedByRelease !== undefined))
      ) {
         refused.set(key, own);
      }
   }
   return refused;
}
