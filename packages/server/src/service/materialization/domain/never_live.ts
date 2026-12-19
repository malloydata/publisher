// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build plan's `neverLive` marker: on a `PersistSourcePlan` or a
 * `refusedSources[]` entry, that the table is the only answer its readers
 * get (an extract's), so a host never plans or serves it with a live
 * fallback. Absent means false.
 *
 * Derived from the entry's resolved `freshness.fallback`, never from its
 * kind ({@link neverLiveOf}): every entry declared `refuse`, and every
 * extract's, planned or refused (docs/extracts.md, "The build plan"), since
 * an extract resolves to `refuse`. Every serving surface fails
 * an extract's readers closed (the query routes, MCP, compile_model,
 * reports and notebooks, the served copy and its variants, discovery, the
 * package-scoped raw-SQL and introspection routes, and extract builds),
 * so a host's fleet gate may key on the release that carries this. Never
 * on an entry that caches a live source.
 *
 * Pure.
 */

/** The wire field for an entry whose table is never live (`neverLive`), or nothing for a cache of a live source. */
export function neverLiveField(neverLive: boolean): { neverLive?: true } {
   return neverLive ? { neverLive: true } : {};
}

/**
 * The `neverLive` field of a plan entry, derived from its resolved freshness,
 * never from its kind: `true` when its fallback refuses a live answer
 * (`refuse`, or the retired `stale_ok`). An extract resolves to
 * {@link EXTRACT_FALLBACK}, fixed, so every extract carries it. The one call
 * every plan entry and refused source takes.
 */
export function neverLiveOf(
   freshness: { fallback?: string | null } | null | undefined,
): { neverLive?: true } {
   const fallback = freshness?.fallback;
   return neverLiveField(fallback === "refuse" || fallback === "stale_ok");
}

/**
 * The fallback an extract (and, later, an ingest) resolves to: it has no
 * warehouse to answer from. Its author may not write one on `#(extract)`.
 */
export const EXTRACT_FALLBACK = "refuse" as const;

/**
 * The refusals a refused source declared `refuse` is held refused for
 * (409 SOURCE_REFUSED, `load-table-unbuilt`) rather than answered live: an
 * address that could not be computed, or an upstream not read, both
 * cleared by a later plan (docs/addressing-design.md §4.1). A terminal
 * refusal (a gate, a given, a dialect) answers live, as before 0.28.0.
 */
export const REFUSED_UNTIL_ADDRESSED: ReadonlySet<string> = new Set([
   "address_unresolved",
   "upstream_unread",
]);

/** Whether `refused`, a refused source, is held refused rather than answered live. */
export function heldRefused(refused: {
   reason: string;
   tier?: string;
   extractFinding?: unknown;
   freshness?: { fallback?: string | null } | null;
}): boolean {
   return (
      refused.tier !== "extract" &&
      refused.extractFinding === undefined &&
      REFUSED_UNTIL_ADDRESSED.has(refused.reason) &&
      neverLiveOf(refused.freshness).neverLive === true
   );
}
