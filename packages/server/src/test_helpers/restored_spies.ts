// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, afterEach, spyOn } from "bun:test";

/**
 * A `spyOn` whose spies are restored after each test, and after the file,
 * however the test ended. Call it at the top of a spec file (or a `describe`)
 * and spy through what it returns.
 *
 * For a spy on a module every spec file shares (`fs`, `fs.promises`): a test
 * that restored its spy in its own `finally` leaves it installed when it
 * times out, since Bun abandons the test and never runs that `finally`. A
 * `mockImplementation` left behind then changes what the rest of the
 * process's specs read, and a later `spyOn` of the same method gets the same
 * spy back, its calls counted from the test that timed out.
 *
 * A test may still restore a spy itself where it must stop spying part way
 * through; restoring twice is harmless.
 */
export function restoredSpies(): typeof spyOn {
   const live: { mockRestore(): void }[] = [];
   const restore = () => {
      for (const spy of live.splice(0).reverse()) spy.mockRestore();
   };
   afterEach(restore);
   afterAll(restore);
   return <T extends object, K extends keyof T>(object: T, key: K) => {
      const spy = spyOn(object, key);
      live.push(spy);
      return spy;
   };
}
