// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import { collectGarbage, heapUsedBytes } from "./heap_used";

const MIB = 2 ** 20;
/** At least 60 MiB of objects, which nothing uses once this returns. */
function filled(): number {
   const objects = Array.from({ length: 1_000_000 }, (_, i) => ({ i, j: [i] }));
   return objects.length && heapUsedBytes();
}

it("gives back at once what nothing uses, while nothing runs", () => {
   collectGarbage();
   const before = heapUsedBytes();
   const full = filled();
   expect(full - before).toBeGreaterThan(40 * MIB);
   collectGarbage();
   expect(heapUsedBytes() - before).toBeLessThan(20 * MIB);
});
