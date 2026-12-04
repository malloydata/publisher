// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The rules `/status`'s extract states are read again by (package.ts,
 * `refreshExtractStatuses` and `extractStatusesNow`): when a new read may
 * start beside reads that hung, and what states read long ago say of their
 * age. Pure.
 */

import type { components } from "../../api";

type ExtractStatus = components["schemas"]["ExtractStatus"];

/** At most this many statuses reads hang at once, whatever their age. */
export const MAX_HUNG_STATUS_READS = 4;

/**
 * Whether a new statuses read may start, given when each read that hung
 * (abandoned at its bound, not yet settled) started: freely below two;
 * at two or more only once the oldest has hung past three ceilings
 * (`abandonMs` each), so reads that never settle cannot freeze `/status`;
 * and never at {@link MAX_HUNG_STATUS_READS}, a freeze the age text then
 * shows.
 */
export function mayStartStatusRead(
   hungSince: readonly number[],
   now: number,
   abandonMs: number,
): boolean {
   if (hungSince.length < 2) return true;
   if (hungSince.length >= MAX_HUNG_STATUS_READS) return false;
   return now - Math.min(...hungSince) >= 3 * abandonMs;
}

/**
 * `statuses`, read `ageMs` ago, as `/status` answers them: as they are while
 * fresh (within `freshMs`), otherwise each with its age in `problem`, saying
 * whether reading them again failed (`failedSince`: a read since failed
 * fast) or has not finished (reads hang).
 */
export function agedStatuses(
   statuses: readonly ExtractStatus[],
   ageMs: number,
   freshMs: number,
   failedSince: boolean,
): ExtractStatus[] {
   if (ageMs <= freshMs) return [...statuses];
   const age = Math.round(ageMs / 1000);
   const note = failedSince
      ? `these states were read ${age}s ago, and could not be read again since`
      : `these states were read ${age}s ago, and reading them again has not finished`;
   return statuses.map((s) => ({
      ...s,
      problem: `${s.problem ? `${s.problem}; ` : ""}${note}`,
   }));
}
