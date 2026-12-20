// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `plannedAddressOf` reads the address its plan recorded for the sourceID:
 * a text address names the table its text defines, whichever compile the
 * caller's source and target came from. A plan that recorded none is
 * addressed from its text addresses, and a source with none throws, never a
 * guessed address.
 */

import { describe, expect, it } from "bun:test";
import { fakeSource } from "../../../test_helpers/materialization_test_fixtures";
import { plannedAddressOf, plannedTargetOf } from "./addressing";

describe("plannedAddressOf", () => {
   const a = fakeSource({ name: "pa_a", sourceEntityId: "addr-a" });
   const b = fakeSource({ name: "pa_b", sourceEntityId: "addr-b" });
   const targetA = plannedTargetOf(a)!;
   const targetB = plannedTargetOf(b)!;
   const plan = {
      tables: { a: { source: a, target: targetA } },
      connectionDigests: { duckdb: "dig" },
      addresses: { a: "recorded" },
   };

   it("reads the recorded address with no target, or with the table's own", () => {
      expect(plannedAddressOf(plan, "a", a)).toBe("recorded");
      expect(plannedAddressOf(plan, "a", a, targetA)).toBe("recorded");
   });

   it("reads the recorded address for another target or another compile's source", () => {
      expect(plannedAddressOf(plan, "a", a, targetB)).toBe("recorded");
      expect(plannedAddressOf(plan, "a", b)).toBe("recorded");
   });

   it("throws for a source the plan could not address", () => {
      expect(() =>
         plannedAddressOf(
            {
               ...plan,
               addresses: {
                  a: { unaddressable: "'pa_a' has no content address: why" },
               },
            },
            "a",
            a,
         ),
      ).toThrow(/has no content address/);
   });

   it("reads the text address when the plan recorded no addresses", () => {
      const real = { ...plan, addresses: undefined };
      // A fixture's target names its own address.
      expect(plannedAddressOf(real, "a", a)).toBe("addr-a");
   });

   it("throws, never guesses, for a real target with no text address", () => {
      const untargeted = { name: "pa_c", connectionName: "duckdb" };
      expect(() =>
         plannedAddressOf(
            {
               connectionDigests: { duckdb: "dig" },
               textAddresses: { c: { untextable: "its text was not read" } },
            },
            "c",
            untargeted as never,
            { buildId: "k", sql: "SELECT 1" } as never,
         ),
      ).toThrow(/its text was not read/);
   });
});
