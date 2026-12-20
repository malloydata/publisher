// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A ledger's generation keys are read only while no release before 0.28.0
 * has changed the entry since: one that did writes `seededBy` and carries
 * the generation keys it does not know unchanged, so they would describe a
 * build that no longer wrote the table (a 0.28 -> 0.27 -> 0.28 round trip).
 */
import { describe, expect, it } from "bun:test";
import { ledgerGeneration, readAdvanceChain } from "./incremental";

const written = {
   advancedBy: "run-28",
   generation: 5,
   seededGeneration: 5,
   advances: [] as unknown[],
};

describe("a ledger's generation keys", () => {
   it("are read as this release wrote them", () => {
      expect(ledgerGeneration(written)).toBe(5);
      expect(readAdvanceChain(written)).toEqual({
         seededGeneration: 5,
         advances: [],
      });
   });

   it("prove nothing once a release before 0.28.0 advanced the entry", () => {
      // 0.27 rewrote advancedBy, wrote its run-keyed history, and carried
      // the generation keys unchanged.
      const rolledBack = {
         ...written,
         advancedBy: "run-27",
         seededBy: "run-28",
         advances: [
            {
               from: "run-28",
               advancedBy: "run-27",
               start: "2026-12-01",
               startType: "date",
            },
         ],
      };
      expect(ledgerGeneration(rolledBack)).toBeUndefined();
      expect(readAdvanceChain(rolledBack)).toBeUndefined();
      // Even with the generation-keyed history intact beside it.
      expect(
         readAdvanceChain({ ...written, seededBy: "run-27" }),
      ).toBeUndefined();
   });
});
