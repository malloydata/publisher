// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { checkExtractInstructions } from "./extract_instructions";
import {
   entryGeneration,
   instructionGeneration,
   isGeneration,
   nextGeneration,
} from "./generation";
import { isExtractGeneration, supersededGenerations } from "./table_ledger";
import type { BuildInstruction, ManifestEntry } from "./types";

/** A stored table's entry, built at `builtAddress`, with `generation`. */
const stored = (generation: number, builtAddress = "m_a"): ManifestEntry =>
   ({
      sourceEntityId: "m_a",
      physicalTableName: "orders_m_a",
      connectionName: "duckdb",
      builtAddress,
      generation,
   }) as ManifestEntry;

describe("one generation rule for stored tables and extracts", () => {
   it("is an integer of 1 or more", () => {
      for (const g of [1, 2, 9_007_199_254_740_991]) {
         expect(isGeneration(g)).toBe(true);
      }
      for (const g of [0, -1, 1.5, "3", null, undefined, Number.NaN]) {
         expect(isGeneration(g)).toBe(false);
      }
   });

   it("reads a stored entry's top-level generation, and none from an entry written before generations", () => {
      expect(entryGeneration(stored(4))).toBe(4);
      const { generation: _g, ...preGeneration } = stored(4);
      expect(entryGeneration(preGeneration)).toBeUndefined();
   });

   it("mints one past every generation known, ignoring what is not one", () => {
      expect(nextGeneration([])).toBe(1);
      expect(nextGeneration([3, 1, 7, 2])).toBe(8);
      expect(nextGeneration([undefined, 0, "9", 2.5, 4])).toBe(5);
   });

   it("holds every instruction's generation to one check", () => {
      expect(instructionGeneration({ generation: 2 }, true)).toEqual({
         generation: 2,
         viaAlias: false,
      });
      expect(instructionGeneration({}, false)).toEqual({
         generation: undefined,
         viaAlias: false,
      });
      expect(instructionGeneration({}, true)).toEqual({
         problem: expect.stringContaining("carry no generation"),
      });
      for (const g of [0, 1.5, "2", null]) {
         expect(instructionGeneration({ generation: g }, false)).toEqual({
            problem: `name generation ${String(g)}, which is not an integer of 1 or more`,
         });
      }
   });

   it("words a stored instruction's problem as an extract's is worded", () => {
      const { problems } = checkExtractInstructions(
         [
            {
               sourceEntityId: "m_a",
               materializedTableId: "t",
               physicalTableName: "orders_m_a",
               generation: 0,
            } as BuildInstruction,
         ],
         [],
      );
      expect(problems).toEqual([
         "buildInstructions for 'm_a' name generation 0, which is not an integer of 1 or more",
      ]);
   });
});

describe("a stored entry's generation is never an extract's", () => {
   it("is not taken for an extract generation", () => {
      expect(isExtractGeneration(stored(5))).toBe(false);
   });

   it("is never given back as a superseded generation", () => {
      const runs = [1, 2, 3].map((n) => ({
         id: String(n),
         committedAt: n,
         entries: [stored(n)],
      }));
      expect(supersededGenerations(runs, "3", 1_000)).toEqual([]);
   });
});
