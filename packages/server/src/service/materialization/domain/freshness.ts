// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a stored table is fresh enough to read at an instant, and what a
 * query does when it is not (the source's `fallback`).
 *
 * Two invariants:
 *  1. Evaluated per query, never at bind: a table that crosses its window
 *     while the package stays loaded must stop serving. The pin
 *     (`binding.ts`) is the one caller.
 *  2. Aged from `dataAsOf` (the snapshot start the host supplies), not from
 *     build completion: the window bounds the data's age.
 *
 * Pure: the caller passes the instant.
 *
 * One model for every mechanism and mode: a `#@ persist`, `#(materialize)` or
 * rollup table, database or `storage=`, built by a standalone run or a host,
 * carries the same three facts on its manifest entry, and they mean the same
 * thing. A host stamps them on the manifest it distributes; a standalone run
 * stamps them from the declarations ({@link declaredFreshnessFacts}).
 */

/**
 * A table at an instant: within its window, or with none (`fresh`); past it
 * and allowed by `fallback=stale_ok` (`stale_ok`); past it otherwise, so
 * answered live (`stale`).
 */
export type Freshness = "fresh" | "stale_ok" | "stale";

/** The freshness facts of a stored table, as a manifest entry spells them. */
interface FreshnessFacts {
   dataAsOf?: string;
   freshnessWindowSeconds?: number;
   freshnessFallback?: FreshnessFallback;
}

/**
 * Evaluate a table's facts at `at`. No declared window, a window without an
 * anchor, or an anchor that does not parse is never stale (a control plane
 * that sends none must not trip every query). Age equal to the window is
 * still fresh.
 */
export function freshnessOf(facts: FreshnessFacts, at: Date): Freshness {
   if (facts.freshnessWindowSeconds == null) return "fresh";
   if (facts.dataAsOf == null) return "fresh";
   const dataAsOfMs = Date.parse(facts.dataAsOf);
   if (Number.isNaN(dataAsOfMs)) return "fresh";
   const ageSeconds = (at.getTime() - dataAsOfMs) / 1000;
   if (ageSeconds <= facts.freshnessWindowSeconds) return "fresh";
   return facts.freshnessFallback === "stale_ok" ? "stale_ok" : "stale";
}

/**
 * The instant, in epoch milliseconds, a table with `facts` stops being read
 * ({@link freshnessOf} turns `stale`): the first moment its age exceeds its
 * window. Undefined when it never does (no window, no anchor, or a
 * `stale_ok` fallback, which keeps it read).
 */
export function stopsReadAt(facts: FreshnessFacts): number | undefined {
   if (facts.freshnessWindowSeconds == null || facts.dataAsOf == null) {
      return undefined;
   }
   if (facts.freshnessFallback === "stale_ok") return undefined;
   const dataAsOfMs = Date.parse(facts.dataAsOf);
   if (Number.isNaN(dataAsOfMs)) return undefined;
   return dataAsOfMs + facts.freshnessWindowSeconds * 1000 + 1;
}

/** The `fallback` values a declaration may give. */
export const FRESHNESS_FALLBACKS = ["live", "stale_ok"] as const;
export type FreshnessFallback = (typeof FRESHNESS_FALLBACKS)[number];

/** Whether `value` is a `fallback` a declaration may give. */
export function isFreshnessFallback(
   value: unknown,
): value is FreshnessFallback {
   return (
      typeof value === "string" &&
      (FRESHNESS_FALLBACKS as readonly string[]).includes(value)
   );
}

/**
 * Why a `freshness.fallback=` value is refused, or undefined when it is one
 * a declaration may give. `fail` is retired, and named as such.
 */
export function freshnessFallbackProblem(value: unknown): string | undefined {
   if (isFreshnessFallback(value)) return undefined;
   if (value === "fail") return FRESHNESS_FALLBACK_FAIL_RETIRED;
   return `has a freshness.fallback= that is not one of ${FRESHNESS_FALLBACKS.join(", ")}`;
}

/** What a declaration of the retired `freshness.fallback="fail"` is told. */
export const FRESHNESS_FALLBACK_FAIL_RETIRED =
   '`freshness.fallback="fail"` is no longer supported: remove it, or use "live" or "stale_ok"';

/** The keys of a `freshness` group: `freshness.window=` and `freshness.fallback=`. */
export const FRESHNESS_KEYS: ReadonlySet<string> = new Set([
   "window",
   "fallback",
]);

/**
 * Why one `freshness` key's value is refused, or undefined when it reads:
 * a window that is not a positive duration ({@link freshnessWindowSeconds}),
 * or a fallback other than `live` or `stale_ok` (the retired `fail` named as
 * such). The one value grammar every route that takes the group reads.
 */
export function freshnessKeyProblem(
   key: "window" | "fallback",
   value: unknown,
): string | undefined {
   if (key === "fallback") return freshnessFallbackProblem(value);
   return typeof value === "string" &&
      freshnessWindowSeconds(value) !== undefined
      ? undefined
      : FRESHNESS_WINDOW_PROBLEM;
}

/**
 * Why a `freshness` group's values cannot be read, or undefined: the first
 * of its window and fallback that {@link freshnessKeyProblem} refuses.
 */
export function freshnessValueProblem(group: {
   has(...path: string[]): boolean;
   text(...path: string[]): string | undefined;
}): string | undefined {
   for (const key of ["window", "fallback"] as const) {
      if (!group.has(key)) continue;
      const problem = freshnessKeyProblem(key, group.text(key));
      if (problem !== undefined) return problem;
   }
   return undefined;
}

/** Seconds per unit of a window: `s`, `m`, `h`, `d`, `w`. */
const WINDOW_UNITS: Readonly<Record<string, number>> = {
   s: 1,
   m: 60,
   h: 3600,
   d: 86_400,
   w: 604_800,
};

/**
 * A declared `freshness.window` in seconds: a positive whole number and one
 * unit (`90s`, `30m`, `24h`, `7d`, `2w`). Undefined for any other text, which
 * a standalone run cannot age a table by.
 */
export function freshnessWindowSeconds(window: string): number | undefined {
   const match = /^\s*(\d+)\s*([smhdw])\s*$/.exec(window);
   if (!match) return undefined;
   const count = Number(match[1]);
   if (!Number.isSafeInteger(count) || count <= 0) return undefined;
   return count * WINDOW_UNITS[match[2]];
}

/**
 * Why a `freshness.window=` value is refused, as a declaration's message
 * says it after the route's name: the window must be a positive duration,
 * a whole number greater than zero and one unit, so `0h`, `-1h` and `1.5h`
 * are each refused with the same rule.
 */
export const FRESHNESS_WINDOW_PROBLEM =
   "has a freshness.window= that is not a positive duration: write a whole " +
   'number greater than zero and one unit (s, m, h, d or w), such as freshness.window="24h"';

/** The units {@link durationSeconds} reads, for a message. */
export const DURATION_UNIT_TEXT = "s, m, h, d or w";

/**
 * A declared duration in seconds (`lookback=`): the one duration grammar,
 * as a window is written, a positive whole number and one unit letter
 * (`90m`, `36h`, `2d`). Undefined for any other text; a word unit
 * (`"2 days"`) is an old key form the load refuses with its rewrite.
 */
export function durationSeconds(text: string): number | undefined {
   return freshnessWindowSeconds(text);
}

/** A declared freshness policy, as a plan source carries it. */
export interface DeclaredFreshness {
   window?: string;
   fallback?: FreshnessFallback;
}

/** The manifest fields a declaration stamps (no anchor: the run supplies it). */
export interface DeclaredFreshnessFacts {
   freshnessWindowSeconds?: number;
   freshnessFallback?: FreshnessFallback;
}

/**
 * The manifest facts the declarations of one table's sources stamp, or
 * undefined when none declares a window or a fallback. Several sources can
 * share one table (one content address): the narrowest window wins, so no
 * source's table is served past its own window, and `stale_ok` holds only
 * when every source on the table says so (`live` otherwise). A
 * source that declares no fallback (a declaration without one, or none at
 * all) votes as no fallback means, stale answers live: beside a `stale_ok`
 * it stamps `live`, so a table's sharers can only tighten one another,
 * never loosen it. A window that does not read as a duration stamps none.
 */
export function declaredFreshnessFacts(
   declarations: readonly (DeclaredFreshness | null | undefined)[],
): DeclaredFreshnessFacts | undefined {
   let window: number | undefined;
   const fallbacks = new Set<FreshnessFallback>();
   let declared = false;
   // A source with no fallback of its own: stale, it answers live.
   let silent = false;
   for (const d of declarations) {
      if (d?.fallback === undefined) silent = true;
      if (!d) continue;
      if (d.window !== undefined) {
         declared = true;
         const seconds = freshnessWindowSeconds(d.window);
         if (seconds !== undefined) {
            window = window === undefined ? seconds : Math.min(window, seconds);
         }
      }
      if (d.fallback !== undefined) {
         declared = true;
         fallbacks.add(d.fallback);
      }
   }
   if (!declared) return undefined;
   if (silent && fallbacks.has("stale_ok")) fallbacks.add("live");
   const fallback: FreshnessFallback | undefined = fallbacks.has("live")
      ? "live"
      : fallbacks.has("stale_ok")
        ? "stale_ok"
        : undefined;
   return {
      ...(window !== undefined ? { freshnessWindowSeconds: window } : {}),
      ...(fallback !== undefined ? { freshnessFallback: fallback } : {}),
   };
}

/**
 * The one declaration that stamps what `declarations` stamp together
 * ({@link declaredFreshnessFacts}): the narrowest window that reads as a
 * duration (else the first window written), and the fallback that rule
 * picks. Null when none declares anything. A table's sources fold into it,
 * so a reader of one declaration per table stamps what the rule stamps for
 * all of them.
 */
export function narrowestFreshness(
   declarations: readonly (DeclaredFreshness | null | undefined)[],
): DeclaredFreshness | null {
   let window: { text: string; seconds?: number } | undefined;
   for (const d of declarations) {
      if (d?.window === undefined) continue;
      const seconds = freshnessWindowSeconds(d.window);
      if (
         window === undefined ||
         (seconds !== undefined &&
            (window.seconds === undefined || seconds < window.seconds))
      ) {
         window = {
            text: d.window,
            ...(seconds !== undefined ? { seconds } : {}),
         };
      }
   }
   const fallback = declaredFreshnessFacts(declarations)?.freshnessFallback;
   if (window === undefined && fallback === undefined) return null;
   return {
      ...(window !== undefined ? { window: window.text } : {}),
      ...(fallback !== undefined ? { fallback } : {}),
   };
}
