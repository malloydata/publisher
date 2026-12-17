// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect } from "bun:test";

/**
 * Assert that `promise` rejects with an error whose message matches
 * `message`, failing when it resolves. Settles the promise itself rather than
 * through `expect(promise).rejects`, which can stall on a large Malloy
 * compile error.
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
