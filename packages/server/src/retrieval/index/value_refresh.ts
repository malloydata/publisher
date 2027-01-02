// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a value index re-reads a dimension over a live source (freshness
 * design v1, docs/freshness.md §3.5): on the dimension's own
 * `#(index) freshness.window`, else the package default window
 * (`materialization.freshness.window`), else the package schedule
 * (`materialization.schedule`: a read is due once the cron has fired since
 * it was made), else every 24 hours.
 *
 * The 24-hour default is the index's alone: a stored table with no window is
 * built once, but an undeclared live-source index keeps re-reading daily.
 *
 * A dimension over a stored table is not timed here: it follows the table's
 * builds, through the bound data its read key carries (values_index.ts).
 *
 * The trigger is the index's own rebuild-behind (engine_state.ts): a ready
 * index whose earliest live-source read has come due is rebuilt behind the
 * one serving, by the first check after a search of the package, and that
 * build re-reads only the dimensions that are due. A load reads what came
 * due before it whether or not anybody searched.
 *
 * Pure.
 */

import { freshnessWindowSeconds } from "../../service/materialization/domain/freshness";
import {
   CronEvaluator,
   resolveIndexFreshness,
} from "../../service/materialization";

/** How often an undeclared live-source index re-reads its values. */
export const UNDECLARED_LIVE_INDEX_REFRESH_SECONDS = 24 * 60 * 60;

/** A live-source dimension's refresh rule. */
export type ValueRefresh =
   | {
        kind: "window";
        seconds: number;
        /** Where it came from: the `#(index)`, the package default, or neither. */
        origin: "index" | "package" | "default";
     }
   | { kind: "schedule"; cron: string };

/** What a package declares that a live-source index refreshes on. */
interface PackageRefresh {
   /** `materialization.freshness.window`. */
   window?: string | null;
   /** `materialization.schedule`. */
   schedule?: string | null;
}

const cron = new CronEvaluator();

/** A window's seconds, when it parses to a positive duration. */
function secondsOf(window: string | null | undefined): number | undefined {
   if (!window) return undefined;
   const seconds = freshnessWindowSeconds(window);
   return seconds !== undefined && seconds > 0 ? seconds : undefined;
}

/**
 * A live-source dimension's refresh rule: its own window, else the
 * package's, else the package schedule, else the 24-hour default. The order
 * is `resolveIndexFreshness`'s, the one home of the index rule the freshness
 * checks read too; a window that does not parse, or a cron that is not
 * valid, is passed over here.
 */
export function valueRefreshOf(
   ownWindow: string | undefined,
   pkg: PackageRefresh,
): ValueRefresh {
   const resolved = resolveIndexFreshness({
      stored: false,
      ...(secondsOf(ownWindow) !== undefined ? { window: ownWindow } : {}),
      ...(secondsOf(pkg.window) !== undefined && pkg.window
         ? { packageWindow: pkg.window }
         : {}),
      schedule:
         pkg.schedule && cron.isValid(pkg.schedule) ? pkg.schedule : null,
   });
   if (resolved && "window" in resolved) {
      return {
         kind: "window",
         seconds: secondsOf(resolved.window)!,
         origin: resolved.origin,
      };
   }
   if (resolved && "schedule" in resolved) {
      return { kind: "schedule", cron: resolved.schedule };
   }
   return {
      kind: "window",
      seconds: UNDECLARED_LIVE_INDEX_REFRESH_SECONDS,
      origin: "default",
   };
}

/** When a read made at `readAtMs` comes due under `rule`, in epoch ms. */
export function readDueAt(rule: ValueRefresh, readAtMs: number): number {
   if (rule.kind === "schedule") {
      return cron.nextAfter(rule.cron, new Date(readAtMs)).getTime();
   }
   return readAtMs + rule.seconds * 1000;
}
