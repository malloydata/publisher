// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The freshness checks a package's derived plan answers (docs/freshness.md,
 * §3.6): the rules that hold one package's freshness settings consistent
 * with each other. Each `enforceable` finding fails the publish and the load
 * (the load gate's text, load_gate_text.ts, `freshnessGateLines`); a
 * structural chain link stays a package warning. The checks on
 * `publisher.json`'s own keys are in package_manifest.ts.
 *
 *  1. a schedule together with any window (`freshness-schedule-with-window`);
 *  2. a stored reader with a shorter window than the stored table it reads,
 *     or a window when that table has none
 *     (`freshness-reader-fresher-than-input`);
 *  3. a freshness key on a rollup, index or extension whose source has a
 *     stored table (`freshness-key-on-follower`);
 *  4. sources sharing one table with different resolved freshness
 *     (`freshness-shared-table-mismatch`);
 *  5. `freshness.max` shorter than the table's resolved window
 *     (`freshness-max-below-window`);
 *  6. `freshness.fallback` on an index (`freshness-fallback-not-allowed`);
 *  8. `refresh=` on an index, which v1 removes (`annotation-retired-key`);
 *  9. under a schedule, `freshness.max` shorter than the longest gap between
 *     firings (`freshness-max-below-schedule-gap`).
 *
 * Pure: the caller passes the plan, the facts the planner recorded and the
 * package's materialization config.
 */

import type { BuildPlan } from "../domain/types";
import type { ExtractPackageWindowMax } from "../domain/extract_generation";
import {
   extractMaxBelowPackageWindowMessage,
   freshnessWindowSeconds,
   isFreshnessFallback,
   refusesPastBound,
   type DeclaredFreshness,
   type FreshnessFallback,
} from "../domain/freshness";
import { authorNameOf } from "./eligibility_collect";
import {
   noFreshnessFacts,
   type FreshnessFacts,
   type IndexFreshnessFact,
} from "../domain/freshness_facts";

export type { IndexFreshnessFact } from "../domain/freshness_facts";

export const FRESHNESS_SCHEDULE_WITH_WINDOW_CODE =
   "freshness-schedule-with-window";
export const FRESHNESS_READER_FRESHER_THAN_INPUT_CODE =
   "freshness-reader-fresher-than-input";
export const FRESHNESS_KEY_ON_FOLLOWER_CODE = "freshness-key-on-follower";
export const FRESHNESS_SHARED_TABLE_MISMATCH_CODE =
   "freshness-shared-table-mismatch";
export const FRESHNESS_MAX_BELOW_WINDOW_CODE = "freshness-max-below-window";
export const FRESHNESS_FALLBACK_NOT_ALLOWED_CODE =
   "freshness-fallback-not-allowed";
/** `refresh=` on `#(index)`, a key the index no longer reads. */
export const INDEX_REFRESH_RETIRED_CODE = "index-retired-key";
/**
 * A model file's `## freshness` (or `## materialization.freshness`), no
 * longer read: a warning, the package still loads.
 */
export const MODEL_FRESHNESS_RETIRED_CODE = "annotation-retired-key";
export const FRESHNESS_MAX_BELOW_SCHEDULE_GAP_CODE =
   "freshness-max-below-schedule-gap";

/** The package's `materialization`, as the checks read it. */
export interface CheckedMaterialization {
   schedule?: string | null;
   freshness?: { window?: string; fallback?: string } | null;
}

/** One check's finding: a load failure, or a package warning when it is not enforceable. */
export interface FreshnessCheckFinding {
   code: string;
   message: string;
   subject?: string;
   model?: string;
   /**
    * False for a chain link that is only structural: it stays a
    * warning, where the others fail the load.
    */
   enforceable: boolean;
}

/**
 * The longest gap, in seconds, between firings of a cron, stopping once a
 * gap passes `stopAbove`; undefined for a cron that is not valid. Passed in
 * by the caller (run/cron_evaluator.ts reads crons), so the checks stay pure.
 */
export type ScheduleGap = (
   schedule: string,
   stopAbove?: number,
) => number | undefined;

interface CheckInput {
   /** Reads a schedule's gaps for check 9; absent, check 9 is skipped. */
   scheduleGap?: ScheduleGap;
   plan: BuildPlan | null;
   facts?: FreshnessFacts;
   indexes?: readonly IndexFreshnessFact[];
   materialization?: CheckedMaterialization | null;
   /**
    * Resolve the plan's freshness again under `materialization`, from
    * `facts`, rather than read what the plan was derived under: how a
    * policy edit is judged before a load derives a plan under it.
    */
   underPolicy?: boolean;
   /**
    * The package's planned extracts. Each `freshness.max=` the package
    * default window bounds is held to `materialization`'s window
    * ({@link extractMaxBelowPackageWindow}).
    */
   extracts?: readonly PolicyBoundExtract[];
}

/** An extract as {@link extractMaxBelowPackageWindow} reads it. */
export interface PolicyBoundExtract {
   modelPath: string;
   packageWindowMax?: ExtractPackageWindowMax;
}

type Entry = NonNullable<BuildPlan["sources"]>[string];

/** How the checks name a planned table: `"name"`, or `view v of s`. */
function nameOf(sourceID: string, entry: Entry): string {
   const author = entry.authorName ?? authorNameOf(sourceID, entry.name);
   if (entry.preaggregate) {
      return `the #(rollup) rollup of "${entry.preaggregate.baseSourceName}" at grain [${entry.preaggregate.grainDimensions.join(", ")}]`;
   }
   return author.startsWith("view ") || author.startsWith("query ")
      ? author
      : `"${author}"`;
}

function where(model: string | undefined): string {
   return model ? ` in ${model}` : "";
}

/** A window as the author wrote it, with `none` for no window. */
function windowText(window: string | null | undefined): string {
   return window ? `freshness.window="${window}"` : "no freshness.window";
}

const PACKAGE_FILE = "publisher.json";

/** What every check reads. */
interface CheckContext {
   sources: Readonly<Record<string, Entry>>;
   facts: FreshnessFacts;
   schedule: string | null;
   packageWindow: string | undefined;
   indexes: readonly IndexFreshnessFact[];
   scheduleGap: ScheduleGap | undefined;
}

/**
 * Every finding of checks 1 to 6, 8 (on an index) and 9 over a derived plan.
 * A source the plan omits or refuses is not checked, nor is a package whose
 * plan failed (a null plan).
 */
export function freshnessCheckFindings(
   input: CheckInput,
): FreshnessCheckFinding[] {
   const facts = input.facts ?? noFreshnessFacts();
   const ctx: CheckContext = {
      sources:
         input.underPolicy && input.facts
            ? underPolicy(
                 input.plan?.sources ?? {},
                 facts,
                 input.materialization,
              )
            : (input.plan?.sources ?? {}),
      facts,
      schedule: input.materialization?.schedule ?? null,
      packageWindow: input.materialization?.freshness?.window,
      indexes: input.indexes ?? [],
      scheduleGap: input.scheduleGap,
   };
   return [
      ...scheduleWithWindow(ctx),
      ...readerFresherThanInput(ctx),
      ...keysOnFollowers(ctx),
      ...indexKeys(ctx),
      ...sharedTableMismatch(ctx),
      ...maxBelowWindow(ctx),
      ...extractMaxBelowPackageWindow(input.extracts ?? [], ctx.packageWindow),
      ...maxBelowScheduleGap(ctx),
   ];
}

/**
 * Check 5 on an extract that takes the package default window: its
 * `freshness.max=` shorter than `packageWindow`. The extract scan reports
 * it under `publisher.json` as the load read it, and drops the extract; an
 * extract the scan kept is reported here only under a window a policy
 * PATCH proposes, which the scan did not see. Its text is the scan's.
 */
function extractMaxBelowPackageWindow(
   extracts: readonly PolicyBoundExtract[],
   packageWindow: string | undefined,
): FreshnessCheckFinding[] {
   const window = packageWindow || undefined;
   const seconds =
      window !== undefined ? freshnessWindowSeconds(window) : undefined;
   if (window === undefined || seconds === undefined) return [];
   const out: FreshnessCheckFinding[] = [];
   for (const e of extracts) {
      const bound = e.packageWindowMax;
      const max = bound ? freshnessWindowSeconds(bound.max) : undefined;
      if (!bound || max === undefined || max >= seconds) continue;
      out.push({
         code: FRESHNESS_MAX_BELOW_WINDOW_CODE,
         message: `${bound.subject}: ${extractMaxBelowPackageWindowMessage(bound.max, window)}`,
         model: e.modelPath,
         enforceable: true,
      });
   }
   return out;
}

/**
 * The plan's tables with their freshness resolved again under
 * `materialization`, as a derivation would resolve it (plan_layers.ts,
 * `resolveFreshness`): per field, the table's own declaration, else the
 * package default; a rollup over a stored base, its base's. A policy
 * PATCH is judged under the policy it proposes, not the one the plan in
 * force was derived under. An extract keeps its own.
 */
function underPolicy(
   sources: BuildPlan["sources"],
   facts: FreshnessFacts,
   materialization: CheckedMaterialization | null | undefined,
): BuildPlan["sources"] {
   const pkg = materialization?.freshness ?? undefined;
   const pkgFallback = isFreshnessFallback(pkg?.fallback)
      ? pkg?.fallback
      : undefined;
   const resolved = (
      id: string,
      seen: Set<string>,
   ): { window?: string; fallback?: string } | null => {
      const own = facts.declared[id];
      const base = facts.follows[id];
      const under =
         base !== undefined && !seen.has(base) && sources[base]
            ? resolved(base, seen.add(base))
            : { window: pkg?.window || undefined, fallback: pkgFallback };
      const window = own?.window ?? under?.window;
      const fallback = own?.fallback ?? under?.fallback;
      if (window === undefined && fallback === undefined) return null;
      return {
         ...(window !== undefined ? { window } : {}),
         ...(fallback !== undefined ? { fallback } : {}),
      };
   };
   const out: BuildPlan["sources"] = {};
   for (const [id, entry] of Object.entries(sources)) {
      out[id] = entry.extract
         ? entry
         : ({
              ...entry,
              freshness: resolved(id, new Set([id])),
           } as typeof entry);
   }
   return out;
}

/** Check 1: a schedule with any window. */
function scheduleWithWindow(ctx: CheckContext): FreshnessCheckFinding[] {
   const { sources, facts, schedule, packageWindow } = ctx;
   const out: FreshnessCheckFinding[] = [];
   // 1. A schedule with any window.
   if (schedule !== null) {
      const fix = `a package refreshes on a schedule or on windows, never both`;
      if (packageWindow) {
         out.push({
            code: FRESHNESS_SCHEDULE_WITH_WINDOW_CODE,
            message:
               `${PACKAGE_FILE} sets materialization.schedule ("${schedule}") and ` +
               `materialization.freshness.window ("${packageWindow}"): ${fix}. ` +
               `Remove the schedule, or the window.`,
            enforceable: true,
         });
      }
      for (const [id, declared] of Object.entries(facts.declared)) {
         const entry = sources[id];
         if (!declared.window || !entry) continue;
         out.push({
            code: FRESHNESS_SCHEDULE_WITH_WINDOW_CODE,
            message:
               `${nameOf(id, entry)} declares freshness.window="${declared.window}", and ` +
               `${PACKAGE_FILE} sets materialization.schedule ("${schedule}"): ${fix}. ` +
               `Remove the window, or the schedule.`,
            subject: entry.name,
            ...(entry.modelPath ? { model: entry.modelPath } : {}),
            enforceable: true,
         });
      }
      for (const index of ctx.indexes ?? []) {
         if (!index.window) continue;
         out.push({
            code: FRESHNESS_SCHEDULE_WITH_WINDOW_CODE,
            message:
               `#(index) on "${index.source}.${index.field}" declares ` +
               `freshness.window="${index.window}", and ${PACKAGE_FILE} sets ` +
               `materialization.schedule ("${schedule}"): ${fix}. Remove the ` +
               `window: under a schedule the index is refreshed when the schedule fires.`,
            subject: index.source,
            ...(index.model ? { model: index.model } : {}),
            enforceable: true,
         });
      }
   }
   return out;
}

/** Check 2: the chain rule. */
function readerFresherThanInput(ctx: CheckContext): FreshnessCheckFinding[] {
   const { sources, facts } = ctx;
   const out: FreshnessCheckFinding[] = [];
   // 2. The chain rule.
   for (const [readerId, links] of Object.entries(facts.links)) {
      const reader = sources[readerId];
      if (!reader) continue;
      const readerWindow = reader.freshness?.window ?? undefined;
      if (!readerWindow) continue;
      const readerSeconds = freshnessWindowSeconds(readerWindow);
      if (readerSeconds === undefined) continue;
      for (const link of links) {
         const input = sources[link.upstream];
         if (!input || link.upstream === readerId) continue;
         if (input.sourceEntityId === reader.sourceEntityId) continue;
         const inputWindow = input.freshness?.window ?? undefined;
         const inputSeconds =
            inputWindow === undefined
               ? undefined
               : freshnessWindowSeconds(inputWindow);
         if (inputSeconds !== undefined && readerSeconds >= inputSeconds) {
            continue;
         }
         const r = nameOf(readerId, reader);
         const i = nameOf(link.upstream, input);
         const fixes =
            inputWindow === undefined
               ? `Give ${i} a freshness.window of at most ${readerWindow}, or remove ${r}'s window (it is then a snapshot, built once).`
               : `Tighten ${i} to a freshness.window of at most ${readerWindow}, or loosen ${r} to at least ${inputWindow}.`;
         out.push({
            code: FRESHNESS_READER_FRESHER_THAN_INPUT_CODE,
            message:
               `${r}${where(reader.modelPath)} (freshness.window="${readerWindow}") ` +
               `is built from the stored table of ${i}${where(input.modelPath)} ` +
               `(${windowText(inputWindow)}), and a table is as old as the ` +
               `data it is built from, so the reader cannot stay inside its ` +
               `window. ${fixes}`,
            subject: reader.name,
            ...(reader.modelPath ? { model: reader.modelPath } : {}),
            enforceable: link.certain,
         });
      }
   }
   return out;
}

/** Check 3 on rollups and extensions. */
function keysOnFollowers(ctx: CheckContext): FreshnessCheckFinding[] {
   const { sources, facts } = ctx;
   const out: FreshnessCheckFinding[] = [];
   // 3. A freshness key on a follower.
   for (const [rollupId, baseId] of Object.entries(facts.follows)) {
      const rollup = sources[rollupId];
      const declared = facts.declared[rollupId];
      if (!rollup || !declared) continue;
      const base = sources[baseId];
      const baseName = rollup.preaggregate?.baseSourceName ?? base?.name;
      out.push({
         code: FRESHNESS_KEY_ON_FOLLOWER_CODE,
         message:
            `${nameOf(rollupId, rollup)} declares ${declaredKeys(declared).join(", ")}, ` +
            `but its base "${baseName}" has a stored table, which the rollup ` +
            `follows: it is built from that table in the same run, and takes ` +
            `its freshness. Remove them; for a rollup that should ` +
            `refresh more slowly than its base, write it as its own ` +
            `#(materialize) source with a longer window.`,
         subject: baseName ?? rollup.name,
         ...(rollup.modelPath ? { model: rollup.modelPath } : {}),
         enforceable: true,
      });
   }
   for (const ext of facts.extensions) {
      if (ext.keys.length === 0) continue;
      out.push({
         code: FRESHNESS_KEY_ON_FOLLOWER_CODE,
         message:
            `"${ext.name}" declares ${ext.keys.join(", ")}, but has no table ` +
            `of its own: it is served from the stored table of "${ext.table}" ` +
            `and takes that table's freshness. Remove them, or ` +
            `declare the freshness on "${ext.table}".`,
         subject: ext.name,
         ...(ext.model ? { model: ext.model } : {}),
         enforceable: true,
      });
   }
   return out;
}

/** Checks 3, 6 and 8 on `#(index)`. */
function indexKeys(ctx: CheckContext): FreshnessCheckFinding[] {
   const { schedule, packageWindow } = ctx;
   const out: FreshnessCheckFinding[] = [];
   for (const index of ctx.indexes ?? []) {
      const keys = [
         ...(index.window ? ["freshness.window"] : []),
         ...(index.fallback ? ["freshness.fallback"] : []),
         ...(index.refresh ? ["refresh"] : []),
      ];
      const subject = {
         subject: index.source,
         ...(index.model ? { model: index.model } : {}),
      };
      const on = `#(index) on "${index.source}.${index.field}"`;
      const resolved = resolveIndexFreshness({
         stored: index.stored,
         ...(index.window ? { window: index.window } : {}),
         ...(packageWindow ? { packageWindow } : {}),
         schedule,
      });
      if (resolved && "follows" in resolved) {
         if (keys.length === 0) continue;
         out.push({
            code: FRESHNESS_KEY_ON_FOLLOWER_CODE,
            message:
               `${on} declares ${keys.join(", ")}, but "${index.source}" has a ` +
               `stored table: the index is refreshed when that table is ` +
               `built, so its own keys are not read. Remove them.`,
            ...subject,
            enforceable: true,
         });
         continue;
      }
      // 6. A fallback on an index, which has no live answer to fall to.
      if (index.fallback) {
         out.push({
            code: FRESHNESS_FALLBACK_NOT_ALLOWED_CODE,
            message:
               `${on} declares freshness.fallback="${index.fallback}", which ` +
               `an index does not read: a value index has no live answer to ` +
               `fall back to. Remove it; #(index) takes only freshness.window.`,
            ...subject,
            enforceable: true,
         });
      }
      // 8. `refresh=` on an index, which v1 removes.
      if (index.refresh) {
         out.push({
            code: INDEX_REFRESH_RETIRED_CODE,
            message:
               `${on} declares refresh="${index.refresh}", which an index ` +
               `does not read: an index refresh re-reads the dimension's ` +
               `values and embeds only the new ones. Remove it; #(index) ` +
               `takes only freshness.window.`,
            ...subject,
            enforceable: true,
         });
      }
   }
   return out;
}

/** Check 4: one table, one freshness. */
function sharedTableMismatch(ctx: CheckContext): FreshnessCheckFinding[] {
   const { sources } = ctx;
   const out: FreshnessCheckFinding[] = [];
   // 4. One table, one freshness.
   const byAddress = new Map<string, [string, Entry][]>();
   for (const [id, entry] of Object.entries(sources)) {
      if (entry.extract) continue;
      const list = byAddress.get(entry.sourceEntityId) ?? [];
      list.push([id, entry]);
      byAddress.set(entry.sourceEntityId, list);
   }
   for (const members of byAddress.values()) {
      if (members.length < 2) continue;
      const keys = new Set(members.map(([, e]) => resolvedKey(e)));
      if (keys.size < 2) continue;
      const sorted = [...members].sort(([a], [b]) => (a < b ? -1 : 1));
      const described = sorted
         .map(
            ([id, e]) =>
               `${nameOf(id, e)}${where(e.modelPath)} (${describeResolved(e)})`,
         )
         .join(", ");
      const [, first] = sorted[0];
      out.push({
         code: FRESHNESS_SHARED_TABLE_MISMATCH_CODE,
         message:
            `${described} share one stored table (they build the same SQL), ` +
            `and one stored table has one freshness. Give them the same ` +
            `freshness.window, freshness.max and freshness.fallback.`,
         subject: first.name,
         ...(first.modelPath ? { model: first.modelPath } : {}),
         enforceable: true,
      });
   }
   return out;
}

/** Check 5: `freshness.max` below the resolved window. */
function maxBelowWindow(ctx: CheckContext): FreshnessCheckFinding[] {
   const { sources, facts } = ctx;
   const out: FreshnessCheckFinding[] = [];
   // 5. `freshness.max` shorter than the resolved window, where the two
   // are not one declaration's own pair (that pair is the route's own
   // `*-invalid` finding, which already fails the load).
   for (const [id, entry] of Object.entries(sources)) {
      const max = entry.freshnessMaxSeconds;
      const window = entry.freshness?.window ?? undefined;
      if (max === undefined || window === undefined) continue;
      if (entry.extract) continue;
      const own = facts.declared[id];
      if (own?.window !== undefined && own.max !== undefined) continue;
      const seconds = freshnessWindowSeconds(window);
      if (seconds === undefined || max >= seconds) continue;
      const subject = {
         subject: entry.name,
         ...(entry.modelPath ? { model: entry.modelPath } : {}),
      };
      if (own?.window !== undefined) {
         // Its own window, and the bound of the stored table it follows: a
         // pair no one declaration wrote. Any other table's own window was
         // checked against its own max, or it has none of its own.
         if (!facts.follows[id]) continue;
         out.push({
            code: FRESHNESS_MAX_BELOW_WINDOW_CODE,
            message:
               `${nameOf(id, entry)} declares freshness.window="${window}", ` +
               `longer than the freshness.max (${durationText(max)}) it takes ` +
               `from the stored table it follows: the table would expire ` +
               `before it is ever stale. Remove its window, or raise that ` +
               `table's freshness.max to at least ${window}.`,
            ...subject,
            enforceable: true,
         });
         continue;
      }
      // A follower that declares no max of its own holds its base's max
      // against its base's window: the base's own finding (or its route's
      // `*-invalid`) already reports that pair.
      if (facts.follows[id] && own?.max === undefined) continue;
      const from = facts.follows[id]
         ? "the window of the stored table it follows"
         : `the package default window in ${PACKAGE_FILE}`;
      out.push({
         code: FRESHNESS_MAX_BELOW_WINDOW_CODE,
         message:
            `${nameOf(id, entry)} declares freshness.max="${own?.max ?? durationText(max)}", ` +
            `shorter than ${from} (freshness.window="${window}") it takes: the ` +
            `table would expire before it is ever stale. Raise its ` +
            `freshness.max to at least ${window}.`,
         ...subject,
         enforceable: true,
      });
   }
   return out;
}

/** Check 9: `freshness.max` below a schedule's gap. */
function maxBelowScheduleGap(ctx: CheckContext): FreshnessCheckFinding[] {
   const { sources, facts, schedule } = ctx;
   const out: FreshnessCheckFinding[] = [];
   // 9. Under a schedule, `freshness.max` at least the longest gap.
   if (schedule !== null && ctx.scheduleGap) {
      // A follower that declares no max of its own holds its base's, which
      // the base's own finding reports.
      const maxes = Object.entries(sources).filter(
         ([id, e]) =>
            e.freshnessMaxSeconds !== undefined &&
            !(facts.follows[id] && facts.declared[id]?.max === undefined),
      );
      if (maxes.length > 0) {
         // Scanning stops once a gap exceeds every declared max.
         const gap = ctx.scheduleGap(
            schedule,
            Math.max(...maxes.map(([, e]) => e.freshnessMaxSeconds!)),
         );
         for (const [id, entry] of maxes) {
            if (gap === undefined || entry.freshnessMaxSeconds! >= gap) {
               continue;
            }
            out.push({
               code: FRESHNESS_MAX_BELOW_SCHEDULE_GAP_CODE,
               message:
                  `${nameOf(id, entry)} declares freshness.max=` +
                  `"${facts.declared[id]?.max ?? durationText(entry.freshnessMaxSeconds!)}", ` +
                  `shorter than a gap of ${durationText(gap)} between firings ` +
                  `of materialization.schedule "${schedule}": ` +
                  `the table would expire between scheduled rebuilds. Raise ` +
                  `freshness.max to at least ${durationText(gap)}, or remove it.`,
               subject: entry.name,
               ...(entry.modelPath ? { model: entry.modelPath } : {}),
               enforceable: true,
            });
         }
      }
   }
   return out;
}

/** The freshness keys a declaration writes, as `freshness.window="1h"`. */
function declaredKeys(d: DeclaredFreshness): string[] {
   return [
      ...(d.window !== undefined ? [`freshness.window="${d.window}"`] : []),
      ...(d.max !== undefined ? [`freshness.max="${d.max}"`] : []),
      ...(d.fallback !== undefined
         ? [`freshness.fallback="${d.fallback}"`]
         : []),
   ];
}

/**
 * A plan entry's resolved freshness, compared as durations (`24h` equals
 * `1d`), with no fallback read as `live`, and the bound as the table is held to it (twice the window when
 * it declares no max).
 */
function resolvedKey(e: Entry): string {
   const window =
      typeof e.freshness?.window === "string"
         ? freshnessWindowSeconds(e.freshness.window)
         : undefined;
   const fallback = refusesPastBound(
      (e.freshness?.fallback ?? undefined) as FreshnessFallback | undefined,
   )
      ? "refuse"
      : "live";
   const bound =
      e.freshnessMaxSeconds ?? (window !== undefined ? window * 2 : undefined);
   return `${window ?? ""}|${bound ?? ""}|${fallback}`;
}

function describeResolved(e: Entry): string {
   const parts = [windowText(e.freshness?.window)];
   if (e.freshnessMaxSeconds !== undefined) {
      parts.push(`freshness.max ${durationText(e.freshnessMaxSeconds)}`);
   }
   if (e.freshness?.fallback) {
      parts.push(`freshness.fallback="${e.freshness.fallback}"`);
   }
   return parts.join(", ");
}

/** Seconds as the largest whole unit: `7d`, `90m`, `45s`. */
export function durationText(seconds: number): string {
   for (const [unit, size] of [
      ["w", 604_800],
      ["d", 86_400],
      ["h", 3600],
      ["m", 60],
   ] as const) {
      if (seconds >= size && seconds % size === 0)
         return `${seconds / size}${unit}`;
   }
   return `${seconds}s`;
}

/**
 * The window a live-source `#(index)` is held to (docs/freshness.md, §3.5):
 * its own window, else the package default window, else the package
 * schedule. Undefined when none applies: the index refresh then re-reads
 * every 24 hours (the index's own default, docs/freshness.md §3.5). An index
 * over a stored table follows that table's builds and has none of its own.
 * Read by the checks here and by the index refresh
 * (`retrieval/index/value_refresh.ts`), so the rule has one home.
 */
export function resolveIndexFreshness(input: {
   stored: boolean;
   window?: string;
   packageWindow?: string;
   schedule?: string | null;
}):
   | { follows: "table" }
   | { window: string; origin: "index" | "package" }
   | { schedule: string }
   | undefined {
   if (input.stored) return { follows: "table" };
   if (input.window) return { window: input.window, origin: "index" };
   if (input.packageWindow) {
      return { window: input.packageWindow, origin: "package" };
   }
   if (input.schedule) return { schedule: input.schedule };
   return undefined;
}
