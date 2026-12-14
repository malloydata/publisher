// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A name a model declares but does not let a caller reach answers as a name
 * the model does not declare at all: the same status, message and
 * diagnostics. The query route and the compile route each refuse caller text
 * that reaches such a name with the boundary's generic 404, while a name that
 * names nothing gets the compiler's problems. So on that 404, the text is
 * asked again with each unreachable name respelled as one that names nothing
 * ({@link respellNames}), and the answer to that, with the names written
 * back, is the answer.
 */

import { MalloyError } from "@malloydata/malloy";
import { NotQueryableError, OffSurfaceError } from "../errors";
import { UnpublishedSourceError } from "./discovery_lock";
import type { Respelling } from "./query_text";

/**
 * The boundary's 404 that a missing name does not get: not an explained
 * {@link OffSurfaceError}, which an ungated model gives a real name on
 * purpose. The {@link UnpublishedSourceError} a `run:` target gets counts
 * only with `runTarget`: the query route gives a missing target that same
 * refusal, while /compile gives it the compiler's problems.
 */
export function isGenericRefusal(error: unknown, runTarget = false): boolean {
   return (
      error instanceof NotQueryableError &&
      !(error instanceof OffSurfaceError) &&
      (runTarget || !(error instanceof UnpublishedSourceError))
   );
}

/** `value` with every string in it restored, arrays and plain objects walked. */
export function restoredValue<T>(value: T, respelling: Respelling): T {
   const walk = (v: unknown): unknown => {
      if (typeof v === "string") return respelling.restore(v);
      if (Array.isArray(v)) return v.map(walk);
      if (v !== null && typeof v === "object") {
         const proto = Object.getPrototypeOf(v);
         if (proto !== Object.prototype && proto !== null) return v;
         return Object.fromEntries(
            Object.entries(v).map(([k, inner]) => [k, walk(inner)]),
         );
      }
      return v;
   };
   return walk(value) as T;
}

/**
 * The respelled text's error, as the error the original text answers with:
 * its message and any compile problems restored in place, so its class, and
 * with it the status and reason it answers with, is unchanged.
 */
export function restoredError(error: unknown, respelling: Respelling): unknown {
   if (!(error instanceof Error)) return error;
   error.message = respelling.restore(error.message);
   // A field the answer is rebuilt from later, such as the refused name an
   // UnpublishedSourceError writes its caller's message from.
   for (const [key, value] of Object.entries(error)) {
      if (typeof value === "string") {
         Object.assign(error, { [key]: respelling.restore(value) });
      }
   }
   if (error instanceof MalloyError) {
      const problems = restoredValue([...error.problems], respelling);
      error.problems.splice(0, error.problems.length, ...problems);
   }
   return error;
}
