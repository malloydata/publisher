// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { UPSTREAM_CHECK_INCOMPLETE } from "../materialization/domain/omitted_sources";
import type { Package } from "../package/package";

/** The least time between two re-checks of one version a query's rejection starts. */
export const QUERY_RECHECK_INTERVAL_MS = 60_000;

/**
 * When a version holding a refusal a missing table made is
 * first re-checked on Publisher's own timer; each re-check that finds it
 * still refused doubles the wait, up to {@link REFUSED_RECHECK_MAX_MS}.
 * Internal constants, not settings.
 */
export const REFUSED_RECHECK_BASE_MS = 2 * 60_000;
export const REFUSED_RECHECK_MAX_MS = 30 * 60_000;
/** Each timed re-check's delay is spread by up to this fraction either way. */
const REFUSED_RECHECK_JITTER = 0.2;
/**
 * The most timed re-checks that reload versions at once, per environment;
 * the opt-in sweep's take at most one less, leaving one to a refusal's.
 */
export const REFUSED_RECHECK_CONCURRENCY = 2;

/**
 * The delay before the `attempt`th timed re-check of a version (0 the
 * first): `baseMs` doubled per attempt, at most `maxMs`, spread by
 * {@link REFUSED_RECHECK_JITTER} either way, so versions refused together
 * (a connection-wide incident) do not re-check together.
 */
export function refusedRecheckDelay(
   attempt: number,
   baseMs: number,
   maxMs: number,
   random: () => number = Math.random,
): number {
   const plain = Math.min(baseMs * 2 ** Math.min(attempt, 30), maxMs);
   return Math.round(
      plain *
         (1 - REFUSED_RECHECK_JITTER + 2 * REFUSED_RECHECK_JITTER * random()),
   );
}

/** A timed re-check whose copy left service before it ran: it loads nothing. */
export class StaleRecheckError extends Error {
   constructor(packageName: string, versionId: string) {
      super(
         `Version ${versionId} of package ${packageName} left service before its timed re-check ran.`,
      );
   }
}

/**
 * Whether `loaded`'s plan left a source out because this server's session
 * broker turned away the catalog read of a table it reads, with no earlier
 * reading of it (`upstream_check_incomplete`): a check that did not finish,
 * which the timed re-check reads again. A plan that cannot be read now says
 * nothing.
 */
export function holdsIncompleteUpstreamCheck(
   loaded: Pick<Package, "getBuildPlan">,
): boolean {
   try {
      // The stored plan alone: only a stored source reads an upstream table.
      return (
         loaded.getBuildPlan({ mechanism: "stored" })?.omittedSources ?? []
      ).some((o) => o.reason === UPSTREAM_CHECK_INCOMPLETE);
   } catch {
      return false;
   }
}
