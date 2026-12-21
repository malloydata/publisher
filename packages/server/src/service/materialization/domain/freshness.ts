// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a stored table may be read at an instant, and what a query does
 * once it may not (the source's `fallback`).
 *
 * Three states (docs/inputs.md, §5, "Expiry is a contract break"): `fresh`
 * up to the window, `stale` from the window to the bound, and `expired`
 * past the bound, where the bound is `freshness.max`, or twice the window
 * when no max is given (docs/freshness.md). A `fresh` or
 * `stale` table serves (a stale one marked so); an `expired` one has lost
 * its binding, and the source answers per its fallback.
 *
 * Two invariants:
 *  1. Evaluated per query, never at bind: a table that crosses its bound
 *     while the package stays loaded must stop serving. The pin
 *     (`binding.ts`) is the one caller.
 *  2. Aged from `dataAsOf` (the snapshot start the host supplies), not from
 *     build completion: the window bounds the data's age.
 *
 * Pure: the caller passes the instant.
 *
 * One model for every mechanism and mode: a `#@ persist`, `#(materialize)` or
 * rollup table or an extract's, built by a standalone run or a host,
 * is held to the facts its declarations give ({@link declaredFreshnessFacts}),
 * and they mean the same thing. The declaration alone decides them: a
 * manifest carries a table's `dataAsOf` and nothing else about its
 * freshness, and the bind stamps the rest from the declarations
 * ({@link withDeclaredFreshness}).
 */

/**
 * A table at an instant: within its window, or with none (`fresh`); past
 * its window and within its bound (`stale`, still read, marked stale); past
 * its bound (`expired`, not read).
 */
export type Freshness = "fresh" | "stale" | "expired";

/** The freshness facts of a stored table, as a manifest entry spells them. */
interface FreshnessFacts {
   dataAsOf?: string;
   freshnessWindowSeconds?: number;
   /**
    * The declared `freshness.max`, when one is declared; otherwise the bound
    * is twice the window.
    */
   freshnessMaxSeconds?: number;
   /**
    * What the table's source answers past its bound (`live` or `refuse`);
    * carried for the caller, never read by {@link freshnessOf}.
    */
   freshnessFallback?: string;
}

/**
 * `facts` held to its table's declarations alone: its window, fallback and
 * max replaced by the declared ones (`declared`, {@link
 * declaredFreshnessFacts}), and left out where the declarations give none.
 * Whatever `facts` carried for them before (a host's manifest entry, say)
 * is never read. The one stamping step every kind's table passes through
 * when a snapshot is made. Unchanged (the same object) when it already
 * carries exactly the declared facts.
 */
export function withDeclaredFreshness<
   T extends {
      freshnessWindowSeconds?: number;
      freshnessFallback?: FreshnessFallback;
      freshnessMaxSeconds?: number;
   },
>(facts: T, declared: DeclaredFreshnessFacts | undefined): T {
   if (
      facts.freshnessWindowSeconds === declared?.freshnessWindowSeconds &&
      facts.freshnessFallback === declared?.freshnessFallback &&
      facts.freshnessMaxSeconds === declared?.freshnessMaxSeconds
   ) {
      return facts;
   }
   const {
      freshnessWindowSeconds: _window,
      freshnessFallback: _fallback,
      freshnessMaxSeconds: _max,
      ...rest
   } = facts;
   return {
      ...rest,
      ...(declared?.freshnessWindowSeconds !== undefined
         ? { freshnessWindowSeconds: declared.freshnessWindowSeconds }
         : {}),
      ...(declared?.freshnessFallback !== undefined
         ? { freshnessFallback: declared.freshnessFallback }
         : {}),
      ...(declared?.freshnessMaxSeconds !== undefined
         ? { freshnessMaxSeconds: declared.freshnessMaxSeconds }
         : {}),
   } as T;
}

/**
 * The bound of a table with `facts`, in seconds: its declared
 * `freshness.max`, or twice its window when it has none (docs/freshness.md).
 * Undefined with neither.
 */
export function freshnessBoundSeconds(
   facts: Pick<
      FreshnessFacts,
      "freshnessWindowSeconds" | "freshnessMaxSeconds"
   >,
): number | undefined {
   if (facts.freshnessMaxSeconds != null) return facts.freshnessMaxSeconds;
   if (facts.freshnessWindowSeconds == null) return undefined;
   return facts.freshnessWindowSeconds * 2;
}

/**
 * The anchor a table's age is read from, in epoch milliseconds: its
 * `dataAsOf`, or undefined when it has none or it does not parse. A table
 * whose age cannot be read is expired under any bound, however long: its
 * source answers per its fallback (live, or refused), and a host that sends
 * no `dataAsOf` never serves a stored table as fresh.
 */
function anchorMs(facts: Pick<FreshnessFacts, "dataAsOf">): number | undefined {
   if (facts.dataAsOf == null) return undefined;
   const ms = Date.parse(facts.dataAsOf);
   return Number.isNaN(ms) ? undefined : ms;
}

/**
 * Evaluate a table's facts at `at`. No declared window or max is never
 * stale. A window or max with a missing or unparseable `dataAsOf` is
 * expired, whatever the bound ({@link anchorMs}). Age equal to the window is
 * still fresh, and age equal to the bound still stale.
 */
export function freshnessOf(facts: FreshnessFacts, at: Date): Freshness {
   const bound = freshnessBoundSeconds(facts);
   if (bound === undefined) return "fresh";
   const anchor = anchorMs(facts);
   if (anchor === undefined) return "expired";
   const ageSeconds = (at.getTime() - anchor) / 1000;
   if (ageSeconds > bound) return "expired";
   const window = facts.freshnessWindowSeconds;
   return window === undefined || ageSeconds <= window ? "fresh" : "stale";
}

/**
 * The instant, in epoch milliseconds, a table with `facts` expires
 * ({@link freshnessOf} turns `expired`): the first moment its age exceeds
 * its bound, aged from the same anchor ({@link anchorMs}). A table with no
 * readable `dataAsOf` has always been expired: the epoch (0). Undefined
 * when it never expires (no bound).
 */
export function expiresAt(facts: FreshnessFacts): number | undefined {
   const bound = freshnessBoundSeconds(facts);
   if (bound === undefined) return undefined;
   const anchor = anchorMs(facts);
   if (anchor === undefined) return 0;
   return anchor + bound * 1000 + 1;
}

/**
 * The `fallback` values a declaration may give: `live` (the default) answers
 * live past the bound, provided the upstream is bound; `refuse` refuses the
 * source past the bound (409 `SOURCE_REFUSED`, `load-table-expired`).
 */
export const FRESHNESS_FALLBACKS = ["live", "refuse"] as const;

export type FreshnessFallback = (typeof FRESHNESS_FALLBACKS)[number];

/**
 * Whether a table whose fallback is `fallback` is refused past its bound
 * rather than answered live: `refuse`.
 */
export function refusesPastBound(
   fallback: FreshnessFallback | undefined,
): boolean {
   return fallback === "refuse";
}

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
 * a declaration may give. `fail` and `stale_ok` are retired, and named as
 * such.
 */
export function freshnessFallbackProblem(value: unknown): string | undefined {
   if (isFreshnessFallback(value)) return undefined;
   if (value === "fail") return FRESHNESS_FALLBACK_FAIL_RETIRED;
   if (value === "stale_ok") return FRESHNESS_FALLBACK_STALE_OK_RETIRED;
   return `has a freshness.fallback= that is not one of ${FRESHNESS_FALLBACKS.join(", ")}`;
}

/** What a declaration of the retired `freshness.fallback="stale_ok"` is told. */
const FRESHNESS_FALLBACK_STALE_OK_RETIRED =
   '`freshness.fallback="stale_ok"` is no longer supported: write freshness.fallback="refuse", which refuses past the freshness bound while every stored table within it serves, marked stale (or remove it, to answer live past the bound)';

/** What a declaration of the retired `freshness.fallback="fail"` is told. */
const FRESHNESS_FALLBACK_FAIL_RETIRED =
   '`freshness.fallback="fail"` is no longer supported: remove it, or use "live" or "refuse"';

/**
 * The keys of a `freshness` group: `freshness.window=`, `freshness.fallback=`
 * and `freshness.max=` (the bound; read from the source's own declaration
 * only, never inherited from the model file or the package).
 */
export const FRESHNESS_KEYS: ReadonlySet<string> = new Set([
   "window",
   "fallback",
   "max",
]);

/**
 * Why one `freshness` key's value is refused, or undefined when it reads:
 * a window that is not a positive duration ({@link freshnessWindowSeconds}),
 * one longer than {@link MAX_DURATION_SECONDS},
 * or a fallback other than `live` or `refuse` (the retired `fail` and
 * `stale_ok` named as such). The one
 * value grammar every route that takes the group reads.
 */
export function freshnessKeyProblem(
   key: "window" | "fallback" | "max",
   value: unknown,
): string | undefined {
   if (key === "fallback") return freshnessFallbackProblem(value);
   const readable =
      typeof value === "string" && freshnessWindowSeconds(value) !== undefined;
   if (readable) return undefined;
   if (typeof value === "string" && durationTooLong(value)) {
      return `has a freshness.${key}= that ${DURATION_TOO_LONG_PROBLEM}`;
   }
   return key === "max" ? FRESHNESS_MAX_PROBLEM : FRESHNESS_WINDOW_PROBLEM;
}

/**
 * Why a `freshness` group's values cannot be read, or undefined: the first
 * of its window and fallback that {@link freshnessKeyProblem} refuses.
 */
export function freshnessValueProblem(group: {
   has(...path: string[]): boolean;
   text(...path: string[]): string | undefined;
}): string | undefined {
   for (const key of ["window", "fallback", "max"] as const) {
      if (!group.has(key)) continue;
      const problem = freshnessKeyProblem(key, group.text(key));
      if (problem !== undefined) return problem;
   }
   return maxShorterThanWindow(group.text("window"), group.text("max"));
}

/**
 * Why a `freshness.max=` shorter than its own `freshness.window=` is
 * refused, or undefined: such a table would expire before it is ever stale.
 */
export function maxShorterThanWindow(
   window: string | undefined,
   max: string | undefined,
): string | undefined {
   const w = window === undefined ? undefined : freshnessWindowSeconds(window);
   const m = max === undefined ? undefined : freshnessWindowSeconds(max);
   return w !== undefined && m !== undefined && m < w
      ? `has a freshness.max= (${max}) shorter than its freshness.window= (${window}): the table would expire before it is ever stale`
      : undefined;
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
 * The longest duration any route reads: 24855 days (about 68 years), the
 * largest whole number of days whose seconds fit a signed 32-bit count
 * (2,147,472,000 <= 2^31 - 1), as a SQL interval written from it must. Every
 * date it is added to stays a valid `Date` (which ends about 275,000 years
 * out). A duration between this bound and the `Date` limit used to load;
 * it is refused now, so every duration fits a 32-bit interval. A tighter
 * bound may come in a minor release.
 */
export const MAX_DURATION_SECONDS = 24_855 * 86_400;

/** A duration's count and unit as written, before any bound. */
function writtenDurationSeconds(text: string): number | undefined {
   const match = /^\s*(\d+)\s*([smhdw])\s*$/.exec(text);
   if (!match) return undefined;
   const count = Number(match[1]);
   if (!Number.isSafeInteger(count) || count <= 0) return undefined;
   return count * WINDOW_UNITS[match[2]];
}

/**
 * A declared `freshness.window` in seconds: a positive whole number and one
 * unit (`90s`, `30m`, `24h`, `7d`, `2w`), at most
 * {@link MAX_DURATION_SECONDS}. Undefined for any other text, which a
 * standalone run cannot age a table by.
 */
export function freshnessWindowSeconds(window: string): number | undefined {
   const seconds = writtenDurationSeconds(window);
   return seconds !== undefined && seconds <= MAX_DURATION_SECONDS
      ? seconds
      : undefined;
}

/**
 * Whether `text` is written as a duration (a positive whole number and one
 * unit) longer than {@link MAX_DURATION_SECONDS}, which every route refuses.
 */
export function durationTooLong(text: string): boolean {
   const seconds = writtenDurationSeconds(text);
   return seconds !== undefined && seconds > MAX_DURATION_SECONDS;
}

/** Why a duration longer than {@link MAX_DURATION_SECONDS} is refused, after the key it is written on. */
export const DURATION_TOO_LONG_PROBLEM =
   "is longer than 24855 days, the longest duration any route reads: write " +
   '24855d or less, such as "30d"';

/**
 * Why a `freshness.window=` value is refused, as a declaration's message
 * says it after the route's name: the window must be a positive duration,
 * a whole number greater than zero and one unit, so `0h`, `-1h` and `1.5h`
 * are each refused with the same rule.
 */
export const FRESHNESS_WINDOW_PROBLEM =
   "has a freshness.window= that is not a positive duration: write a whole " +
   'number greater than zero and one unit (s, m, h, d or w), such as freshness.window="24h"';

/** Why a `freshness.max=` value is refused, as {@link FRESHNESS_WINDOW_PROBLEM} says it. */
export const FRESHNESS_MAX_PROBLEM =
   "has a freshness.max= that is not a positive duration: write a whole " +
   'number greater than zero and one unit (s, m, h, d or w), such as freshness.max="48h"';

/** The units {@link durationSeconds} reads, for a message. */
export const DURATION_UNIT_TEXT = "s, m, h, d or w";

/**
 * A declared duration in seconds (`lookback=`): the one duration grammar,
 * as a window is written, a positive whole number and one unit letter
 * (`90m`, `36h`, `2d`), at most {@link MAX_DURATION_SECONDS}. Undefined
 * for any other text; a word unit (`"2 days"`) is an old key form the load
 * refuses with its rewrite.
 */
export function durationSeconds(text: string): number | undefined {
   return freshnessWindowSeconds(text);
}

/** A declared freshness policy, as a plan source carries it. */
export interface DeclaredFreshness {
   window?: string;
   fallback?: FreshnessFallback;
   /** `freshness.max=`, from the source's own declaration only. */
   max?: string;
}

/** The manifest fields a declaration stamps (no anchor: the run supplies it). */
export interface DeclaredFreshnessFacts {
   freshnessWindowSeconds?: number;
   freshnessFallback?: FreshnessFallback;
   /** The declared `freshness.max`, in seconds. */
   freshnessMaxSeconds?: number;
}

/**
 * The manifest facts one table's declaration stamps, or undefined when it
 * declares no window, fallback or max. One stored table has one freshness
 * (docs/freshness.md, §3.4): nothing folds the declarations of several
 * sources on one table together. A window or max that does not read as a duration stamps none.
 */
export function declaredFreshnessFacts(
   declaration: DeclaredFreshness | null | undefined,
): DeclaredFreshnessFacts | undefined {
   if (!declaration) return undefined;
   const window =
      declaration.window === undefined
         ? undefined
         : freshnessWindowSeconds(declaration.window);
   const max =
      declaration.max === undefined
         ? undefined
         : freshnessWindowSeconds(declaration.max);
   const fallback: FreshnessFallback | undefined = declaration.fallback;
   if (
      declaration.window === undefined &&
      declaration.max === undefined &&
      fallback === undefined
   ) {
      return undefined;
   }
   return {
      ...(window !== undefined ? { freshnessWindowSeconds: window } : {}),
      ...(fallback !== undefined ? { freshnessFallback: fallback } : {}),
      ...(max !== undefined ? { freshnessMaxSeconds: max } : {}),
   };
}

/**
 * What a stored answer does when its store fails at run time: `live`, retry
 * it on the warehouse; `base`, fall to the base source (a rollup, which only
 * accelerates, so it falls to its base source); `refuse`, never answer from
 * the warehouse; undefined, return the error. One rule, resolved where a
 * binding's freshness is: a `refuse` fallback
 * refuses whatever the kind.
 */
export type StoreFailureFallback = "live" | "base" | "refuse";

export function storeFailureFallbackOf(
   kind: string,
   fallback: FreshnessFallback | undefined,
): StoreFailureFallback | undefined {
   if (refusesPastBound(fallback)) return "refuse";
   if (kind === "rollup") return "base";
   return fallback === "live" ? "live" : undefined;
}

/**
 * The finding (`freshness-max-below-window`) on an extract whose
 * `freshness.max=` is shorter than the package default window it takes.
 */
export function extractMaxBelowPackageWindowMessage(
   max: string,
   window: string,
): string {
   return `freshness.max="${max}" is shorter than the package default window (freshness.window="${window}") in publisher.json it takes: the extract would fail before it is ever stale. Raise its freshness.max to at least ${window}`;
}
