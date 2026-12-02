// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build plan's `neverLive` marker: on a `PersistSourcePlan` or a
 * `refusedSources[]` entry, that the table is the only answer its readers
 * get (an extract's), so a host never plans or serves it with a live
 * fallback. Absent means false.
 *
 * Marked. A host that reads `neverLive` relies on every serving surface
 * failing an extract's readers closed, which each does: readers are bound at
 * load; the served copy's same-catalog move refuses a declared target's
 * name; the raw-SQL and introspection routes refuse a package's bound
 * connection and its targets; a `storage=` build refuses a bound
 * connection; and a stored source over a reader fails the load
 * (docs/extracts.md). No plan entry is an extract's until Publisher builds
 * extracts, so no response carries it; the control plane gates its fleet on
 * the release whose responses first do. It is set here, in one place.
 *
 * Pure.
 */

/** Whether the plan says `neverLive` at all: on, since every surface fails an extract's readers closed. */
const NEVER_LIVE_EMITTED = true;

/**
 * The wire field for an entry whose table is never live (`neverLive`), or
 * nothing for an entry that is a cache of a live source.
 */
export function neverLiveField(neverLive: boolean): { neverLive?: true } {
   return NEVER_LIVE_EMITTED && neverLive ? { neverLive: true } : {};
}
