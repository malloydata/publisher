// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// admitRead's zone rule, pinned at each place it applies: before the gate
// (the row scope, the caller's filters, the result) and past it, and on a
// zoned type nested in a record or list; and its number-given rule, with the
// reason it declines by on each side of the gate.

import { describe, expect, it } from "bun:test";

import {
   admitRead,
   type AdmissionVerdict,
   type ComparisonProbes,
   keepsGatesWhenReadExact,
   type ReadFacts,
} from "./admission";
import type { TableRead } from "./gate_policy";

/** Every probe answered with no refusal: only the zone rule can decline. */
const CLEAR: ComparisonProbes = {
   source: { refusal: undefined },
   stored: { refusal: undefined },
};
const PROBES: ReadFacts["probes"] = {
   scope: CLEAR,
   filters: CLEAR,
   result_ordered: CLEAR,
   result_grouped: CLEAR,
};

/** A `storage=` table kept past its own gate, its gate columns of `types`. */
function stored(types: readonly string[]): TableRead {
   return { tier: "storage", ownGateKept: true, gateColumnTypes: types };
}

const ZONED = stored(["TIMESTAMP WITH TIME ZONE"]);
const NAIVE = stored(["TIMESTAMP"]);

function facts(over: Partial<ReadFacts>): ReadFacts {
   return {
      pastEntryPointGate: false,
      compositeRowFilter: false,
      reads: undefined,
      columnsListed: true,
      probes: PROBES,
      ...over,
   };
}

const reasonOf = (v: AdmissionVerdict) =>
   v.admit === false ? v.reason : v.admit;

/** No `where:` scopes the rows, so the row-scope rule does not apply. */
const UNSCOPED = { scoped: false, gated: false };

describe("admitRead's zone rule before the gate", () => {
   const scoped = { scoped: true, gated: false };

   it("declines a row scope over a gate column stored with a zone, on the served copy and a rollup", () => {
      for (const leg of ["served", "rollup"] as const) {
         expect(
            reasonOf(admitRead(leg, [ZONED], facts({ reads: scoped }))),
         ).toBe("row_scope_comparison");
         expect(
            reasonOf(admitRead(leg, [NAIVE], facts({ reads: scoped }))),
         ).toBe(true);
      }
   });

   it("declines the caller's filters applied to a table whose gate column is stored with a zone", () => {
      const filtersOn = (t: TableRead) =>
         facts({
            reads: UNSCOPED,
            queryFilters: { applies: true, reads: "string", tables: [t] },
         });
      expect(reasonOf(admitRead("served", [ZONED], filtersOn(ZONED)))).toBe(
         "query_filter_comparison",
      );
      expect(reasonOf(admitRead("served", [NAIVE], filtersOn(NAIVE)))).toBe(
         true,
      );
   });

   it("declines a result read from a table whose gate column is stored with a zone", () => {
      const resultOn = (t: TableRead) =>
         facts({
            reads: UNSCOPED,
            resultOrder: { applies: true, reads: "read", tables: [t] },
         });
      expect(reasonOf(admitRead("served", [ZONED], resultOn(ZONED)))).toBe(
         "result_order_comparison",
      );
      expect(reasonOf(admitRead("served", [NAIVE], resultOn(NAIVE)))).toBe(
         true,
      );
   });

   it("leaves a database table's zoned column to its own comparison", () => {
      const db: TableRead = {
         tier: "database",
         gateColumnTypes: ["TIMESTAMP WITH TIME ZONE"],
      };
      expect(
         reasonOf(admitRead("served", [db], facts({ reads: scoped }))),
      ).toBe(true);
   });
});

describe("admitRead's zone rule past the gate", () => {
   const past = facts({
      pastEntryPointGate: true,
      reads: { scoped: false, gated: true },
   });

   it("keeps the gates over a naive timestamp, never over a zoned one", () => {
      for (const leg of ["served", "rollup"] as const) {
         expect(reasonOf(admitRead(leg, [NAIVE], past))).toBe(true);
         expect(reasonOf(admitRead(leg, [ZONED], past))).toBe("row_level_gate");
         expect(keepsGatesWhenReadExact(leg, [NAIVE])).toBe(true);
         expect(keepsGatesWhenReadExact(leg, [ZONED])).toBe(false);
      }
   });

   it("matches a zone nested in a record or a list, and either spelling", () => {
      for (const type of [
         "STRUCT(at TIMESTAMP WITH TIME ZONE)",
         "TIMESTAMP WITH TIME ZONE[]",
         "STRUCT(k VARCHAR, v STRUCT(at TIMESTAMPTZ)[])",
         "timestamptz",
      ]) {
         const t = stored([type]);
         expect(reasonOf(admitRead("served", [t], past))).toBe(
            "row_level_gate",
         );
         expect(keepsGatesWhenReadExact("served", [t])).toBe(false);
         expect(
            reasonOf(
               admitRead(
                  "served",
                  [t],
                  facts({ reads: { scoped: true, gated: false } }),
               ),
            ),
         ).toBe("row_scope_comparison");
      }
   });

   it("does not read a zone into a type that only names one", () => {
      const t = stored(["STRUCT(timestamptz_label VARCHAR)"]);
      expect(reasonOf(admitRead("served", [t], past))).toBe(true);
   });
});

describe("admitRead's number-given rule", () => {
   const EXACT = (type: string): TableRead => ({
      ...stored([type]),
      gateColumnsExactRecorded: true,
   });
   const scoped = facts({ reads: { scoped: true, gated: false } });
   const past = facts({
      pastEntryPointGate: true,
      reads: { scoped: false, gated: true },
   });
   const doubled = (f: ReadFacts): ReadFacts => ({
      ...f,
      doubleNumberGiven: true,
   });

   it("declines a row scope over an exact number column compared as a double as row_scope_inexact", () => {
      for (const type of ["DECIMAL(20,0)", "BIGINT", "INTEGER"]) {
         expect(reasonOf(admitRead("served", [EXACT(type)], scoped))).toBe(
            true,
         );
         expect(
            reasonOf(admitRead("served", [EXACT(type)], doubled(scoped))),
         ).toBe("row_scope_inexact");
      }
   });

   it("keeps no gate over an exact number column compared as a double, past the gate, as row_level_gate", () => {
      for (const leg of ["served", "rollup"] as const) {
         expect(reasonOf(admitRead(leg, [EXACT("DECIMAL(20,0)")], past))).toBe(
            true,
         );
         expect(
            reasonOf(admitRead(leg, [EXACT("DECIMAL(20,0)")], doubled(past))),
         ).toBe("row_level_gate");
      }
   });

   it("leaves a string column and a database table as they are", () => {
      expect(
         reasonOf(admitRead("served", [EXACT("VARCHAR")], doubled(past))),
      ).toBe(true);
      const db: TableRead = { tier: "database", gateColumnTypes: ["BIGINT"] };
      expect(reasonOf(admitRead("served", [db], doubled(past)))).toBe(true);
   });
});
