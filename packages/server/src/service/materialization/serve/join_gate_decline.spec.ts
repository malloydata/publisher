// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The rollup leg's pre-proof for a join branch past an entry-point gate
 * (`joinGateDecline`, the ungated-rows rule): the branch may answer only
 * when its joined base is ungated and re-applies no read-time term, and
 * every field the gate reads is one of the query source's own plain
 * columns. Anything else declines as `rollup_row_level_gate`. End to end in
 * tests/component/r4/g_mixed_join_rollup.
 */

import { describe, expect, it } from "bun:test";
import type { EnforcedGates } from "../../access_record";
import type { RollupVariantPlan } from "../domain/table_plans";
import { joinGateDecline } from "./rollup_variants";

/** The query source: plain columns, a computed dimension, a join, a measure. */
const STRUCT = {
   fields: [
      { name: "carrier", type: "string" },
      { name: "region", type: "string", as: "area" },
      { name: "upper_carrier", type: "string", e: { node: "function_call" } },
      { name: "segments", type: "table", join: "many" },
      {
         name: "flight_count",
         type: "number",
         expressionType: "aggregate",
         e: { node: "aggregate" },
      },
   ],
};

function plan(over: Partial<RollupVariantPlan> = {}): RollupVariantPlan {
   return { baseGated: false, ...over } as RollupVariantPlan;
}

function gates(over: Partial<EnforcedGates>): EnforcedGates {
   return { authorize: [], accessFilter: [], ...over };
}

const declineCode = (
   g: EnforcedGates,
   p: RollupVariantPlan = plan(),
): string | undefined => joinGateDecline(g, STRUCT, p)?.code;

describe("joinGateDecline", () => {
   it("lets the branch answer when the gate reads only the query source's own plain columns", () => {
      expect(
         declineCode(gates({ accessFilter: ["carrier = $CARRIER"] })),
      ).toBeUndefined();
      // A column renamed in the source, read by its own name.
      expect(
         declineCode(gates({ accessFilter: ["area = $R"] })),
      ).toBeUndefined();
      // A lock reading only givens reads no field at all.
      expect(
         declineCode(gates({ authorize: ["$ROLE = 'admin'"] })),
      ).toBeUndefined();
   });

   it("declines a gate that reads a computed dimension, a join or a measure", () => {
      for (const expr of [
         "upper_carrier = $CARRIER",
         "segments.kind = 'q'",
         "flight_count > 2",
      ]) {
         expect({
            expr,
            code: declineCode(gates({ accessFilter: [expr] })),
         }).toEqual({ expr, code: "rollup_row_level_gate" });
      }
      // In a lock as in a row filter.
      expect(declineCode(gates({ authorize: ["flight_count > 2"] }))).toBe(
         "rollup_row_level_gate",
      );
   });

   it("declines when any one of several gates reads past the plain columns", () => {
      expect(
         declineCode(
            gates({
               accessFilter: ["carrier = $CARRIER"],
               authorize: ["segments.kind = 'q'"],
            }),
         ),
      ).toBe("rollup_row_level_gate");
   });

   it("declines whatever the gate reads when the joined base is gated, or not known ungated", () => {
      const plainGate = gates({ accessFilter: ["carrier = $CARRIER"] });
      expect(declineCode(plainGate, plan({ baseGated: true }))).toBe(
         "rollup_row_level_gate",
      );
      expect(declineCode(plainGate, plan({ baseGated: undefined }))).toBe(
         "rollup_row_level_gate",
      );
   });

   it("declines when the base re-applies a read-time term", () => {
      expect(
         declineCode(
            gates({ accessFilter: ["carrier = $CARRIER"] }),
            plan({ readTimeTerms: [{}] as never }),
         ),
      ).toBe("rollup_row_level_gate");
   });
});
