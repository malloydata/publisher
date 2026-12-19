// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { checkExtractInstructions } from "./extract_instructions";
import {
   buildIdentity,
   entryGeneration,
   generationAddress,
   generationMinter,
   instructionGeneration,
   isGeneration,
   nextGeneration,
   sameBuild,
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

   it("counts a stored entry's generation at its builtAddress and an extract's at its extract.address", () => {
      expect(generationAddress(stored(3, "m_built"))).toBe("m_built");
      expect(
         generationAddress({
            builtAddress: "ignored",
            extract: { address: "x__x0123" },
         }),
      ).toBe("x__x0123");
      // An entry that names neither counts nowhere: no other is its build.
      expect(generationAddress({})).toBeUndefined();
      expect(generationAddress({ builtAddress: "" })).toBeUndefined();
   });

   it("mints a standalone run's generation per built address", () => {
      const mint = generationMinter([
         stored(3, "m_a"),
         stored(5, "m_a"),
         // Filed under m_a, built at m_b: counts at m_b alone.
         { ...stored(9, "m_b"), sourceEntityId: "m_a" },
         // Written before generations: counts nowhere.
         { sourceEntityId: "m_c", physicalTableName: "t", builtAddress: "m_c" },
      ]);
      expect(mint("m_a")).toBe(6);
      expect(mint("m_b")).toBe(10);
      expect(mint("m_c")).toBe(1);
      expect(mint("m_new")).toBe(1);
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

describe("which build an entry names", () => {
   it("is its generation at the address it counts at, never its clock", () => {
      const a = { ...stored(3), builtAt: "2026-01-01T00:00:00.000Z" };
      const b = { ...stored(3), builtAt: "2026-02-01T00:00:00.000Z" };
      expect(sameBuild({ entry: a }, { entry: b })).toBe(true);
      expect(sameBuild({ entry: a }, { entry: stored(4) })).toBe(false);
      // The same number counted at another address is another build.
      expect(sameBuild({ entry: a }, { entry: stored(3, "m_b") })).toBe(false);
   });

   it("counts a record that names no address at the address it was read under", () => {
      const read = { generation: 3 };
      expect(sameBuild({ entry: read, at: "m_a" }, { entry: stored(3) })).toBe(
         true,
      );
      expect(sameBuild({ entry: read, at: "m_b" }, { entry: stored(3) })).toBe(
         false,
      );
      // Read under no address: one build with none.
      expect(buildIdentity(read)).toBeUndefined();
      expect(sameBuild({ entry: read }, { entry: read })).toBe(false);
   });

   it("names an entry written before stored generations by its builtAt alone (deprecated)", () => {
      const at = (builtAt?: string) => ({ ...(builtAt ? { builtAt } : {}) });
      expect(
         sameBuild({ entry: at("2026-01-01") }, { entry: at("2026-01-01") }),
      ).toBe(true);
      expect(
         sameBuild({ entry: at("2026-01-01") }, { entry: at("2026-01-02") }),
      ).toBe(false);
      // Never one build with an entry that names a generation.
      expect(
         sameBuild(
            { entry: at("2026-01-01") },
            { entry: { ...stored(1), builtAt: "2026-01-01" } },
         ),
      ).toBe(false);
   });
});
