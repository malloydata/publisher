// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What status reports of each stored table's freshness (freshness design
 * v1, docs/freshness.md §3.3): its window and where it came from, its state,
 * when it is next due, and why its last refresh was skipped. Reported on
 * every serve verdict and materialization summary item of a planned table.
 *
 * The window is the plan entry's resolved `freshness.window`.
 * `freshnessOrigin` reads `package` only when no declaration of the table
 * (or, for a rollup that follows a stored base, of the base) writes a window
 * (`FreshnessFacts.declared`) and the window is the package default's; it
 * reads `table` otherwise. The window must match too: a deprecated
 * extension's keys fold into its base's table (build_plan.ts) without a
 * declaration of the base's own.
 *
 * Pure: the caller passes the instant.
 */

import { freshnessOf, freshnessWindowSeconds } from "./domain/freshness";
import type { FreshnessAwareManifestEntry } from "./domain/types";
import { CronEvaluator } from "./run/cron_evaluator";
import type { ServeVerdict } from "./serve/serve_verdict";

/** One stored table's freshness, as status reports it. */
type TableFreshnessStatus = Pick<
   ServeVerdict,
   | "freshnessWindow"
   | "freshnessOrigin"
   | "freshnessState"
   | "nextDueAt"
   | "lastSkipReason"
>;

/** What {@link tableFreshnessStatus} reads. */
interface TableFreshnessInput {
   /** The plan entry's resolved window. */
   window?: string | null;
   /**
    * The window the table's own declaration writes, or the declaration of
    * the stored base it follows (`FreshnessFacts`); absent when the window
    * is the package default's.
    */
   ownWindow?: string | null;
   /** The package default window (`materialization.freshness.window`). */
   packageWindow?: string | null;
   /**
    * The package schedule (`materialization.schedule`), only when this
    * server's scheduler arms it: absent with the scheduler off, a policy
    * that disarms it, or a host that owns the binding, so no due time is
    * claimed that nothing here will act on.
    */
   schedule?: string | null;
   /**
    * Whether the bound table is simulated: it never ages and no run builds
    * it, so it is never due.
    */
   simulated?: boolean;
   /** The table's bound entry, if a table is bound. */
   bound?: FreshnessAwareManifestEntry;
   /** Why this server's last run skipped its refresh, if it did. */
   skipReason?: string;
   now: Date;
}

const cron = new CronEvaluator();

/** Whether two windows are one duration (`24h` and `1d`). */
function sameWindow(a: string, b: string): boolean {
   const x = freshnessWindowSeconds(a);
   return x !== undefined && x === freshnessWindowSeconds(b);
}

/** One table's freshness status. */
export function tableFreshnessStatus(
   input: TableFreshnessInput,
): TableFreshnessStatus {
   const out: TableFreshnessStatus = {};
   const window = input.window ?? undefined;
   if (window) {
      out.freshnessWindow = window;
      out.freshnessOrigin =
         !input.ownWindow &&
         input.packageWindow &&
         sameWindow(window, input.packageWindow)
            ? "package"
            : "table";
   }
   if (input.bound) out.freshnessState = freshnessOf(input.bound, input.now);
   const nextDue = input.simulated ? undefined : nextDueOf(input, window);
   // A time past the last a `Date` holds has no ISO form: left unreported
   // rather than failing the whole status.
   const due = nextDue === undefined ? undefined : new Date(nextDue);
   if (due && !Number.isNaN(due.getTime())) out.nextDueAt = due.toISOString();
   if (input.skipReason) out.lastSkipReason = input.skipReason;
   return out;
}

/** When the table next comes due, in epoch ms; undefined when never. */
function nextDueOf(
   input: TableFreshnessInput,
   window: string | undefined,
): number | undefined {
   if (input.schedule && cron.isValid(input.schedule)) {
      // The first fire after the table was last built: a fire missed since
      // reads as past due until a run builds it again.
      const built = Date.parse(
         input.bound?.builtAt ?? input.bound?.dataAsOf ?? "",
      );
      // A bound table with no time it was built or read is aged from the
      // epoch, as serving ages it (freshnessOf): due now.
      if (input.bound && Number.isNaN(built)) return input.now.getTime();
      const from = Number.isNaN(built) ? input.now : new Date(built);
      return cron.nextAfter(input.schedule, from).getTime();
   }
   const seconds = window ? freshnessWindowSeconds(window) : undefined;
   if (seconds === undefined || !input.bound) return undefined;
   // No `dataAsOf`, or one that does not parse: aged from the epoch, as
   // serving ages it (freshnessOf, which reads it expired), so due now.
   const at = Date.parse(input.bound.dataAsOf ?? "");
   return Number.isNaN(at) ? input.now.getTime() : at + seconds * 1000;
}
