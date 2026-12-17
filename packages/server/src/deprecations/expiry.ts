// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The register's rules over time: which entries are due at a version (the
 * expiry gate, expiry.spec.ts), and whether an entry's dates and slips are
 * well formed (registry.spec.ts). Pure, so a spec can feed it a fixture
 * register and a version.
 */

import type { Deprecation, Release, RemovalPoint } from "./types";

/** `a` compared with `b` as versions: negative, zero or positive. */
export function compareReleases(a: Release, b: Release): number {
   const [x, y] = [a.split(".").map(Number), b.split(".").map(Number)];
   for (let i = 0; i < 3; i++) {
      const d = (x[i] ?? 0) - (y[i] ?? 0);
      if (d !== 0) return d;
   }
   return 0;
}

const isRelease = (point: RemovalPoint): point is Release =>
   point !== "v0-retirement";

/**
 * The entries due at `version`: not a guard, and `removeIn` a release at or
 * below it. Still in the register, each is a removal that did not ship. A
 * tombstone is due too: its removal deletes its message and turns the row
 * into a guard (types.ts, `Kind`), which keeps the refusal and is never due.
 */
export function dueAt(
   entries: readonly Deprecation[],
   version: Release,
): Deprecation[] {
   return entries.filter(
      (entry) =>
         entry.kind !== "guard" &&
         isRelease(entry.removeIn) &&
         compareReleases(entry.removeIn, version) <= 0,
   );
}

/** The release from which the two-minor cap holds: entries added from here. */
export const CAP_FROM: Release = "0.27.0";

/** Whether `text` is a real day written YYYY-MM-DD (not `2026-02-30`). */
function isCalendarDate(text: string): boolean {
   if (!/^\d{4}-\d{2}-\d{2}$/.test(text)) return false;
   const date = new Date(`${text}T00:00:00Z`);
   return !Number.isNaN(date.getTime()) && date.toISOString().startsWith(text);
}

/** What is wrong with one entry's dates and slips, or nothing. */
export function entryProblems(entry: Deprecation, today: string): string[] {
   const problems: string[] = [];
   const at = `${entry.id}:`;
   if (isRelease(entry.removeIn) && !/^\d+\.\d+\.0$/.test(entry.removeIn)) {
      problems.push(`${at} removeIn ${entry.removeIn} is not a minor (x.y.0)`);
   }
   // A deprecation warns in at least one release before the one removing it.
   if (
      isRelease(entry.removeIn) &&
      compareReleases(entry.removeIn, entry.deprecatedIn) <= 0
   ) {
      problems.push(`${at} removeIn is not after deprecatedIn`);
   }
   if (entry.uses.length === 0 && !entry.uncountedBecause) {
      problems.push(`${at} counts nothing and does not say why`);
   }
   if (entry.kind === "guard" && entry.waitsOn) {
      problems.push(`${at} a guard never expires, so it waits on nothing`);
   }
   // A new entry without a host to wait on goes within two minors.
   if (
      !entry.waitsOn &&
      entry.kind !== "guard" &&
      isRelease(entry.removeIn) &&
      entry.removeIn !== "1.0.0" &&
      compareReleases(entry.deprecatedIn, CAP_FROM) >= 0
   ) {
      const [dMajor, dMinor] = entry.deprecatedIn.split(".").map(Number);
      const [rMajor, rMinor] = entry.removeIn.split(".").map(Number);
      // A removal in a later major is past the cap too: only 1.0.0 is exempt.
      if (rMajor !== dMajor || rMinor - dMinor > 2) {
         problems.push(
            `${at} removeIn is more than two minors past deprecatedIn with nothing to wait on`,
         );
      }
   }
   const slips = entry.waitsOn?.slips ?? [];
   if (slips.length > 0) {
      const last = slips[slips.length - 1];
      if (last.to !== entry.removeIn) {
         problems.push(`${at} removeIn is not its last slip's \`to\``);
      }
      for (const slip of slips) {
         if (!isCalendarDate(slip.date)) {
            problems.push(
               `${at} a slip's date ${slip.date} is not a YYYY-MM-DD day`,
            );
         } else if (slip.date > today) {
            problems.push(`${at} a slip dated ${slip.date} is in the future`);
         }
      }
      if (
         slips.length > 2 &&
         entry.removeIn !== "1.0.0" &&
         entry.removeIn !== "v0-retirement"
      ) {
         problems.push(
            `${at} past two slips, removeIn must be 1.0.0 or v0-retirement`,
         );
      }
   }
   return problems;
}
