// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Discovery under a lock: which sources a caller cannot enter, decided on the
 * `#(secure)` givens the trusted tier set for them, so `get_context` and the
 * REST model read can omit those sources the way they omit a source locked
 * with `#(authorize) false`.
 *
 * Only a SECURE given takes part. A plain given is whatever the request
 * supplies, so hiding on it would hide nothing from a caller who can send
 * any value; a lock term that reads a plain given is simply not evaluated
 * here and the source stays visible. A lock term that reads a secure given
 * the trusted tier did not supply cannot admit the caller, so the source is
 * omitted. Row filters (`#(access_filter)`) never hide anything: they scope
 * rows, not schema.
 *
 * With no givens supplied nothing is omitted, which is what every caller saw
 * before this existed. This is discovery, not enforcement: the query route's
 * gates decide what is served, and they decide the same way whether or not a
 * source was listed.
 */

import type { GivenValue } from "@malloydata/malloy";
import type { Model } from "./model";

/**
 * The names among `sourceNames` whose `#(authorize)` lock cannot admit a
 * caller holding `givens`, judged on secure givens only and decided by the
 * query route's own evaluator (`QueryGovernor.lockOutcome`). Empty when
 * `givens` is absent.
 */
export async function lockedForCaller(
   model: Pick<Model, "lockOutcome">,
   sourceNames: Iterable<string>,
   givens: Readonly<Record<string, GivenValue>> | undefined,
): Promise<Set<string>> {
   const locked = new Set<string>();
   if (!givens) return locked;
   for (const name of sourceNames) {
      const outcome = await model.lockOutcome(name, givens, {
         secureOnly: true,
      });
      if (outcome !== "admit") locked.add(name);
   }
   return locked;
}
