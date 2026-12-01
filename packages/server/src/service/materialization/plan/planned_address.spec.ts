// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `plannedAddressOf` reads the address its plan recorded only for the table
 * planned at that sourceID, over that table's own target: a caller passing
 * another source or another target gets the address computed for what it
 * passed, never the plan's.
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

   it("computes for a target other than the table's own", () => {
      expect(plannedAddressOf(plan, "a", a, targetB)).toBe("addr-b");
   });

   it("computes for a source that is not the table planned there", () => {
      expect(plannedAddressOf(plan, "a", b)).toBe("addr-b");
   });

   it("computes when the plan recorded no addresses", () => {
      expect(plannedAddressOf({ ...plan, addresses: undefined }, "a", a)).toBe(
         "addr-a",
      );
   });
});
