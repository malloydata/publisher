// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { byReadCost } from "./read_cost";

const rollup = (name: string, grain: string[]) => ({
   rollupSourceName: name,
   grainDimensions: grain,
});

describe("byReadCost", () => {
   it("tries a coarser rollup first, then by name", () => {
      const plans = [
         rollup("z", ["a"]),
         rollup("y", ["a", "b"]),
         rollup("x", ["b"]),
         rollup("w", ["a", "b", "c"]),
      ];
      expect(
         [...plans].sort(byReadCost).map((p) => p.rollupSourceName),
      ).toEqual(["x", "z", "y", "w"]);
   });
});
