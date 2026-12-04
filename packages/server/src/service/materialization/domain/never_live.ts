// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build plan's `neverLive` marker: on a `PersistSourcePlan` or a
 * `refusedSources[]` entry, that the table is the only answer its readers
 * get (an extract's), so a host never plans or serves it with a live
 * fallback. Absent means false.
 *
 * Emission is held off. A host that reads `neverLive` relies on every serving
 * surface failing an extract's readers closed, and today one does not yet:
 * the served copy's same-catalog move, the raw-SQL routes, `storage=`
 * passthrough builds and stored sources over an extract's readers still
 * reach a table by name rather than through the package's binding. The
 * control plane gates its fleet on the release that turns this on, so it
 * stays off until those are closed, and then flips here, in one place.
 *
 * Pure.
 */

/** Whether the plan says `neverLive` at all. Off until every surface fails an extract's readers closed. */
const NEVER_LIVE_EMITTED = false;

/**
 * The wire field for an entry whose table is never live (`neverLive`), or
 * nothing: always nothing while emission is held off, and nothing for an
 * entry that is a cache of a live source.
 */
export function neverLiveField(neverLive: boolean): { neverLive?: true } {
   return NEVER_LIVE_EMITTED && neverLive ? { neverLive: true } : {};
}
