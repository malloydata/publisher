// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build plan's `neverLive` marker: on a `PersistSourcePlan` or a
 * `refusedSources[]` entry, that the table is the only answer its readers
 * get (an extract's), so a host never plans or serves it with a live
 * fallback. Absent means false.
 *
 * Emitted on every extract's entry, planned or refused (docs/extracts.md,
 * "The build plan"): extracts are built, and every serving surface fails
 * an extract's readers closed (the query routes, MCP, compile_model,
 * reports and notebooks, the served copy and its variants, discovery, the
 * package-scoped raw-SQL and introspection routes, and `storage=` builds),
 * so a host's fleet gate may key on the release that carries this. Never
 * on an entry that caches a live source.
 *
 * Pure.
 */

/** The wire field for an entry whose table is never live (`neverLive`), or nothing for a cache of a live source. */
export function neverLiveField(neverLive: boolean): { neverLive?: true } {
   return neverLive ? { neverLive: true } : {};
}
