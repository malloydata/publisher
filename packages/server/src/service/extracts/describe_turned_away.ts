// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which describe findings this server's own session broker caused: a
 * describe it turned away (`sessionBrokerRefusal` on the describe's error,
 * `describe_extract.ts`) says nothing of the origin, so the outcome rule
 * never refuses an extract for it (docs/extracts.md, "Findings"). Findings
 * are marked by identity, never by a field, so no response carries the
 * mark. A leaf: it imports nothing, so the binder, the rewrite and the load
 * worker read it without the describers.
 */

const TURNED_AWAY = new WeakSet<object>();

/** Mark `finding` as one a describe the session broker turned away found. */
export function markTurnedAway(finding: object): void {
   TURNED_AWAY.add(finding);
}

/** `copy`, a finding made from `from`, marked turned away when `from` was. */
export function markTurnedAwayAs<T extends object>(copy: T, from: object): T {
   if (TURNED_AWAY.has(from)) TURNED_AWAY.add(copy);
   return copy;
}

/**
 * Whether `finding` is an origin that could not be described only because
 * this server's session broker had no free session for the describe: a
 * check that did not finish, which says nothing of the origin.
 */
export function describeTurnedAwayByBroker(finding: object): boolean {
   return TURNED_AWAY.has(finding);
}
