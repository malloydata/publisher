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
import { NotQueryableError } from "../../errors";

/**
 * What deciding a caller's locks needs of a model: its query governor's
 * `lockOutcome` (`Model.lockOutcome`). Spelled here rather than as
 * `Pick<Model, …>` so this module, which `model.ts` imports, does not
 * import it back.
 */
export interface LockJudge {
   lockOutcome(
      sourceName: string,
      givens: Readonly<Record<string, GivenValue>>,
      options?: { secureOnly?: boolean },
   ): Promise<string>;
}

/**
 * The names among `sourceNames` whose `#(authorize)` lock cannot admit a
 * caller holding `givens`, judged on secure givens only and decided by the
 * query route's own evaluator (`QueryGovernor.lockOutcome`). Empty when
 * `givens` is absent.
 */
export async function lockedForCaller(
   model: LockJudge,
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

/**
 * The boundary's 404 for a source name the caller sent that a file does not
 * publish, hidden or missing alike (`Model.unpublishedSourceRefusal`).
 *
 * As thrown, its message names no published source: the list it keeps is
 * every caller's, and some of those a caller's givens hide. Only
 * {@link forCaller} (through {@link refusalForCaller}) writes a list into the
 * message, narrowed to what discovery shows that caller. So a path that
 * answers with the error as thrown leaks no locked name. The list and the
 * model are held in private fields, so a logged error never serializes them.
 *
 * It is a NotQueryableError and answers from that kind's row on purpose:
 * only its list differs, never its status or kind. So it lives here, not in
 * errors.ts, whose exported classes each own a kind.
 */
export class UnpublishedSourceError extends NotQueryableError {
   readonly #published: readonly string[];
   readonly #lockModel: LockJudge;

   constructor(
      readonly refusedName: string,
      readonly modelPath: string,
      published: readonly string[],
      lockModel: LockJudge,
      /** The caller's narrowed list, written into the message; only {@link forCaller} passes one. */
      listed?: readonly string[],
   ) {
      super(
         `No published source named '${refusedName}' in ${modelPath}.` +
            (listed === undefined
               ? ""
               : listed.length > 0
                 ? ` Published sources: ${listed.join(", ")}. Fix: query one of those.`
                 : " This model publishes no sources."),
      );
      this.#published = published;
      this.#lockModel = lockModel;
   }

   /**
    * The refusal a caller holding `givens` reads: its message lists only the
    * sources discovery shows them ({@link lockedForCaller}).
    */
   async forCaller(
      givens: Readonly<Record<string, GivenValue>> | undefined,
   ): Promise<UnpublishedSourceError> {
      const locked = await lockedForCaller(
         this.#lockModel,
         this.#published,
         givens,
      );
      const listed = this.#published.filter((name) => !locked.has(name));
      return new UnpublishedSourceError(
         this.refusedName,
         this.modelPath,
         listed,
         this.#lockModel,
         listed,
      );
   }
}

/**
 * `error` as the caller should read it: a boundary refusal that lists the
 * published sources lists only those discovery shows this caller, so the
 * 404 never names a source the model read withholds from them. A hidden
 * name and a missing one are narrowed alike, so their answers stay
 * identical. Any other error, or no givens, comes back unchanged.
 */
export async function refusalForCaller(
   error: unknown,
   givens: Readonly<Record<string, GivenValue>> | undefined,
): Promise<unknown> {
   return error instanceof UnpublishedSourceError
      ? error.forCaller(givens)
      : error;
}
