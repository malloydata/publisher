// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a stored table may be read at an instant, and what a query does
 * once it may not (the source's `fallback`).
 *
 * Three states (docs/inputs.md, §5, "Expiry is a contract break"): `fresh`
 * up to the window, `stale` from the window to the bound, and `expired`
 * past the bound, where the bound is `freshness.max`, or twice the window
 * when no max is given (docs/freshness.md, Decision 12). A `fresh` or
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
 * rollup table, database or `storage=`, built by a standalone run or a host,
 * carries the same facts on its manifest entry, and they mean the same
 * thing. A host stamps them on the manifest it distributes; a standalone run
 * stamps them from the declarations ({@link declaredFreshnessFacts}).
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
    * The effective `freshness.max` ({@link effectiveFreshnessMax}), when one
    * is declared or a host tightened it; otherwise the bound is twice the
    * window.
    */
   freshnessMaxSeconds?: number;
   /**
    * What the table's source answers past its bound: under `refuse` (or the
    * retired `stale_ok`) a table whose age cannot be read is expired, never
    * fresh.
    */
   freshnessFallback?: string;
}

/**
 * The one rule for the `freshness.max` a stored table is held to, for every
 * kind (`#(materialize)`, `#@ persist`, a rollup, a persisted view or named
 * query, an extract): the declaration owns it, and a host may tighten it
 * (send a smaller one) but never loosen it, so a looser host value is
 * clamped to the declaration's. With no declared max, a host's value
 * tightens the default bound, twice the window, and is clamped to it.
 * Undefined when neither gives one (the bound is then the default,
 * {@link freshnessBoundSeconds}).
 */
export function effectiveFreshnessMax(
   declared: number | undefined,
   host: number | undefined,
   windowSeconds: number | undefined,
): number | undefined {
   if (host === undefined) return declared;
   const ceiling =
      declared ?? (windowSeconds === undefined ? undefined : windowSeconds * 2);
   return ceiling === undefined ? host : Math.min(ceiling, host);
}

/**
 * The one rule for the fallback a stored table is held to, as for its max
 * ({@link effectiveFreshnessMax}): a declared `refuse` (or the retired
 * `stale_ok`) is tighten-only, so a host's manifest can never loosen it to
 * `live`; a host may tighten a declared `live` (or none) to `refuse`.
 * Otherwise the host's value stands, as the manifest entry owns it for a
 * stored table.
 */
export function effectiveFreshnessFallback(
   declared: FreshnessFallback | undefined,
   host: FreshnessFallback | undefined,
): FreshnessFallback | undefined {
   if (refusesPastBound(declared)) return "refuse";
   if (refusesPastBound(host)) return "refuse";
   return host;
}

/**
 * `facts` stamped with the fallback it is held to
 * ({@link effectiveFreshnessFallback}): unchanged (the same object) when it
 * already carries it.
 */
export function stampFreshnessFallback<
   T extends { freshnessFallback?: FreshnessFallback },
>(facts: T, declared: FreshnessFallback | undefined): T {
   const fallback = effectiveFreshnessFallback(
      declared,
      facts.freshnessFallback,
   );
   if (fallback === undefined || fallback === facts.freshnessFallback) {
      return facts;
   }
   return { ...facts, freshnessFallback: fallback };
}

/**
 * `facts` stamped with the bound it is held to: its `freshnessMaxSeconds`
 * replaced by {@link effectiveFreshnessMax} of the declaration's max
 * (`declared`) and the host's (the value `facts` carries). The one stamping
 * step every kind's table passes through when a snapshot is made.
 *
 * With no declared max, the declaration's bound is twice its DECLARED
 * window (`declaredWindowSeconds`), which a host may only tighten: neither a
 * host's max nor a host's wider window (whose default bound is twice it), nor
 * a host that sends no window, loosens it. Unchanged (the same object) when
 * nothing tightens what `facts` already carry.
 */
export function stampFreshnessMax<
   T extends { freshnessWindowSeconds?: number; freshnessMaxSeconds?: number },
>(facts: T, declared: number | undefined, declaredWindowSeconds?: number): T {
   let max = effectiveFreshnessMax(
      declared,
      facts.freshnessMaxSeconds,
      declaredWindowSeconds ?? facts.freshnessWindowSeconds,
   );
   if (max === undefined && declaredWindowSeconds !== undefined) {
      // No max anywhere: the default bound would read the entry's window,
      // the host's. Held to the declared one unless the host's is tighter.
      const ceiling = declaredWindowSeconds * 2;
      const hostDefault =
         facts.freshnessWindowSeconds === undefined
            ? undefined
            : facts.freshnessWindowSeconds * 2;
      if (hostDefault === undefined || hostDefault > ceiling) max = ceiling;
   }
   if (max === facts.freshnessMaxSeconds) return facts;
   if (max === undefined) {
      const { freshnessMaxSeconds: _host, ...rest } = facts;
      return rest as T;
   }
   return { ...facts, freshnessMaxSeconds: max };
}

/**
 * The bound of a table with `facts`, in seconds: its effective
 * `freshness.max` ({@link effectiveFreshnessMax}), or twice its window when
 * it has none (docs/freshness.md, Decision 12). Undefined with neither.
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
 * Evaluate a table's facts at `at`. No declared window or max is never
 * stale. A window without an anchor, or an anchor that does not parse, is
 * fresh (a control plane that sends none must not trip every query), except
 * under a fallback that refuses live (`refuse`), where it is expired. Age equal to the window is
 * still fresh, and age equal to the bound still stale.
 */
export function freshnessOf(facts: FreshnessFacts, at: Date): Freshness {
   const bound = freshnessBoundSeconds(facts);
   if (bound === undefined) return "fresh";
   // A table whose age cannot be read: fresh, unless its source refuses a
   // live answer, when an unknown age must never pass for a fresh one.
   const unknown: Freshness = refusesPastBound(
      facts.freshnessFallback as FreshnessFallback | undefined,
   )
      ? "expired"
      : "fresh";
   if (facts.dataAsOf == null) return unknown;
   const dataAsOfMs = Date.parse(facts.dataAsOf);
   if (Number.isNaN(dataAsOfMs)) return unknown;
   const ageSeconds = (at.getTime() - dataAsOfMs) / 1000;
   if (ageSeconds > bound) return "expired";
   const window = facts.freshnessWindowSeconds;
   return window === undefined || ageSeconds <= window ? "fresh" : "stale";
}

/**
 * The instant, in epoch milliseconds, a table with `facts` expires
 * ({@link freshnessOf} turns `expired`): the first moment its age exceeds
 * its bound. Undefined when it never does (no bound or no anchor).
 */
export function expiresAt(facts: FreshnessFacts): number | undefined {
   const bound = freshnessBoundSeconds(facts);
   if (bound === undefined || facts.dataAsOf == null) return undefined;
   const dataAsOfMs = Date.parse(facts.dataAsOf);
   if (Number.isNaN(dataAsOfMs)) return undefined;
   return dataAsOfMs + bound * 1000 + 1;
}

/**
 * The `fallback` values a declaration may give: `live` (the default) answers
 * live past the bound, provided the upstream is bound; `refuse` refuses the
 * source past the bound (409 `SOURCE_REFUSED`, `load-table-expired`).
 */
export const FRESHNESS_FALLBACKS = ["live", "refuse"] as const;

/**
 * The retired `stale_ok`, still read: as `refuse` past the bound, with the
 * load warning {@link FRESHNESS_STALE_OK_RETIRED_CODE} (docs/inputs.md, §5).
 * Within the bound every table serves stale anyway.
 */
export const RETIRED_STALE_OK = "stale_ok";

/** The load warning a declaration of the retired `stale_ok` carries. */
export const FRESHNESS_STALE_OK_RETIRED_CODE = "freshness-stale-ok-retired";

/** What a declaration of the retired `stale_ok` is told. */
export const FRESHNESS_STALE_OK_RETIRED_MESSAGE =
   '`freshness.fallback="stale_ok"` is retired: it is read as "refuse" past the ' +
   "freshness bound, and within the bound every stored table serves, marked stale. " +
   'Write freshness.fallback="refuse" (or remove it, to answer live past the bound)';

export type FreshnessFallback =
   | (typeof FRESHNESS_FALLBACKS)[number]
   | typeof RETIRED_STALE_OK;

/**
 * Whether a table whose fallback is `fallback` is refused past its bound
 * rather than answered live: `refuse`, and the retired `stale_ok`.
 */
export function refusesPastBound(
   fallback: FreshnessFallback | undefined,
): boolean {
   return fallback === "refuse" || fallback === RETIRED_STALE_OK;
}

/** Whether `value` is a `fallback` a declaration may give. */
export function isFreshnessFallback(
   value: unknown,
): value is FreshnessFallback {
   return (
      typeof value === "string" &&
      (value === RETIRED_STALE_OK ||
         (FRESHNESS_FALLBACKS as readonly string[]).includes(value))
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
 * or a fallback other than `live` or `refuse` (the retired `fail` named as
 * such; the retired `stale_ok` still reads, with its load warning). The one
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

/** Why a `freshness.max=` value is refused, as {@link FRESHNESS_WINDOW_PROBLEM} says it. */
export const FRESHNESS_MAX_PROBLEM =
   "has a freshness.max= that is not a positive duration: write a whole " +
   'number greater than zero and one unit (s, m, h, d or w), such as freshness.max="48h"';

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
   /** `freshness.max=`, from the source's own declaration only. */
   max?: string;
}

/** The manifest fields a declaration stamps (no anchor: the run supplies it). */
export interface DeclaredFreshnessFacts {
   freshnessWindowSeconds?: number;
   freshnessFallback?: FreshnessFallback;
   /** The narrowest declared `freshness.max`, in seconds. */
   freshnessMaxSeconds?: number;
}

/**
 * The manifest facts the declarations of one table's sources stamp, or
 * undefined when none declares a window or a fallback. Several sources can
 * share one table (one content address): the narrowest window wins, so no
 * source's table is served past its own window or bound, and the strictest
 * fallback wins: `refuse` when any source on the table refuses past the
 * bound, `live` otherwise when any declares one. The
 * retired `stale_ok` votes as `refuse`, and is stamped as `refuse`. A window
 * that does not read as a duration stamps none.
 */
export function declaredFreshnessFacts(
   declarations: readonly (DeclaredFreshness | null | undefined)[],
): DeclaredFreshnessFacts | undefined {
   let window: number | undefined;
   const bounds: { windowSeconds?: number; maxSeconds?: number }[] = [];
   let declared = false;
   let live = false;
   let refuse = false;
   for (const d of declarations) {
      const maxSeconds =
         d?.max === undefined ? undefined : freshnessWindowSeconds(d.max);
      if (maxSeconds !== undefined) declared = true;
      const windowSeconds =
         d?.window === undefined ? undefined : freshnessWindowSeconds(d.window);
      bounds.push({
         ...(windowSeconds !== undefined ? { windowSeconds } : {}),
         ...(maxSeconds !== undefined ? { maxSeconds } : {}),
      });
      // A source with no fallback of its own answers live past the bound.
      if (d?.fallback === undefined) live = true;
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
         if (refusesPastBound(d.fallback)) refuse = true;
         else live = true;
      }
   }
   if (!declared) return undefined;
   const max = sharedFreshnessMax(bounds);
   // The strictest wins: one source that refuses a
   // live answer refuses for every source on the table.
   const fallback: FreshnessFallback | undefined = refuse
      ? "refuse"
      : live && declarations.some((d) => d?.fallback !== undefined)
        ? "live"
        : undefined;
   return {
      ...(window !== undefined ? { freshnessWindowSeconds: window } : {}),
      ...(fallback !== undefined ? { freshnessFallback: fallback } : {}),
      ...(max !== undefined ? { freshnessMaxSeconds: max } : {}),
   };
}

/**
 * The `freshness.max`, in seconds, of a table several sources share: the
 * smallest of each source's own bound, its declared max, else twice its
 * window, so no source's table serves past the bound it alone would have.
 * Undefined when none declares a max: the default bound, twice the
 * narrowest window, is then already the smallest.
 */
export function sharedFreshnessMax(
   sources: readonly { windowSeconds?: number; maxSeconds?: number }[],
): number | undefined {
   if (!sources.some((s) => s.maxSeconds !== undefined)) return undefined;
   return Math.min(
      ...sources.flatMap((s) =>
         s.maxSeconds !== undefined
            ? [s.maxSeconds]
            : s.windowSeconds !== undefined
              ? [s.windowSeconds * 2]
              : [],
      ),
   );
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
   const facts = declaredFreshnessFacts(declarations);
   const fallback = facts?.freshnessFallback;
   // The narrowest max, as written.
   const max = declarations
      .map((d) => d?.max)
      .filter(
         (m): m is string =>
            m !== undefined &&
            freshnessWindowSeconds(m) === facts?.freshnessMaxSeconds,
      )[0];
   if (window === undefined && fallback === undefined && max === undefined) {
      return null;
   }
   return {
      ...(window !== undefined ? { window: window.text } : {}),
      ...(fallback !== undefined ? { fallback } : {}),
      ...(max !== undefined ? { max } : {}),
   };
}

/**
 * What a stored answer does when its store fails at run time: `live`, retry
 * it on the warehouse; `base`, fall to the base source (a rollup, which only
 * accelerates: Decision 6, "a rollup falls to its base source"); `refuse`,
 * never answer from the warehouse; undefined, return the error. One rule,
 * resolved where a binding's freshness is: a `refuse` (or retired
 * `stale_ok`) fallback refuses whatever the kind (materialization
 * architecture, divergence 11).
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
