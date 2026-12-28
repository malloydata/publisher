// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it, spyOn } from "bun:test";
import { collectGarbage } from "./heap_used";

// How much memory it gives back is not checked here: that depends on what else the
// process holds.
it("runs one full collection, which is over when it returns", () => {
   const gc = spyOn(Bun, "gc").mockImplementation(() => 0);
   try {
      collectGarbage();
      expect(gc.mock.calls).toEqual([[true]]);
   } finally {
      gc.mockRestore();
   }
});
