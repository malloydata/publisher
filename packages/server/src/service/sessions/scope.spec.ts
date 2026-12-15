// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   currentSessionScope,
   withCancelSignal,
   withSessionScope,
} from "./scope";

describe("withCancelSignal", () => {
   it("leaves the scope as it is without a signal", async () => {
      const seen = await withCancelSignal(undefined, async () =>
         currentSessionScope(),
      );
      expect(seen?.signal).toBeUndefined();
   });

   it("puts the signal on the scope", async () => {
      const run = new AbortController();
      const seen = await withCancelSignal(run.signal, async () =>
         currentSessionScope(),
      );
      expect(seen?.signal).toBe(run.signal);
   });

   it("aborts on the scope's own signal as well as the given one", async () => {
      for (const aborter of ["outer", "given"] as const) {
         const outer = new AbortController();
         const given = new AbortController();
         await withSessionScope({ signal: outer.signal }, () =>
            withCancelSignal(given.signal, async () => {
               const signal = currentSessionScope()!.signal!;
               expect(signal.aborted).toBe(false);
               (aborter === "outer" ? outer : given).abort();
               expect(signal.aborted).toBe(true);
            }),
         );
      }
   });
});
