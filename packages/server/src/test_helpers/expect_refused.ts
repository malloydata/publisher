// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect } from "bun:test";

/**
 * Assert that `promise` rejects with an error whose message matches
 * `message`, failing when it resolves. Settles the promise itself rather than
 * through `expect(promise).rejects`, which can stall on a large Malloy
 * compile error, and on Bun 1.4.4 also when a `setImmediate` settles the
 * promise while a timer is pending: it can sleep until that timer fires.
 */
export async function expectRefused(
   promise: Promise<unknown>,
   message: RegExp,
): Promise<void> {
   const outcome = await promise.then(
      () => ({ resolved: true as const }),
      (error: unknown) => ({ resolved: false as const, error }),
   );
   if (outcome.resolved) {
      throw new Error(
         `expected a refusal matching ${message}, but it resolved`,
      );
   }
   const text =
      outcome.error instanceof Error
         ? outcome.error.message
         : String(outcome.error);
   expect(text).toMatch(message);
}
