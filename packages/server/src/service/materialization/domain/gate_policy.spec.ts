// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   answerKeepsGates,
   gateColumnTypeExact,
   legMayPassGate,
   tableKeepsGates,
   type GatedTable,
} from "./gate_policy";

const OWN_GATE = {
   rowLevel: true,
   attributed: true,
   inheritedRowFilter: false,
};
const table = (t: Partial<GatedTable>): GatedTable => ({
   kind: "materialize",
   tier: "storage",
   declaredByPersist: false,
   gate: OWN_GATE,
   ...t,
});

describe("the gate policy's rows", () => {
   it("keeps a materialized or pair table's own row-level gate on either tier (G3), and no other gate", () => {
      for (const kind of ["materialize", "pair"] as const) {
         for (const tier of ["database", "storage"] as const) {
            expect(tableKeepsGates(table({ kind, tier }))).toBe(true);
         }
         for (const gate of [
            { ...OWN_GATE, rowLevel: false },
            { ...OWN_GATE, attributed: false },
            { ...OWN_GATE, inheritedRowFilter: true },
            undefined,
         ]) {
            expect(tableKeepsGates(table({ kind, gate }))).toBe(false);
         }
      }
   });

   it("keeps no rollup's proven base gate that is neither its own nor locks only", () => {
      const rollup = (t: Partial<GatedTable>) =>
         table({ kind: "rollup", gate: undefined, baseGateProven: true, ...t });
      expect(tableKeepsGates(rollup({ tier: "database" }))).toBe(false);
      expect(tableKeepsGates(rollup({ tier: "storage" }))).toBe(false);
   });

   it("keeps a rollup's own proven base gate (G3), on either tier, and no other", () => {
      const own = {
         rowLevel: true,
         attributed: true,
         inheritedRowFilter: false,
      };
      const rollup = (t: Partial<GatedTable>) =>
         table({ kind: "rollup", gate: own, baseGateProven: true, ...t });
      expect(tableKeepsGates(rollup({ tier: "database" }))).toBe(true);
      expect(tableKeepsGates(rollup({ tier: "storage" }))).toBe(true);
      expect(
         tableKeepsGates(
            rollup({
               tier: "storage",
               gate: { ...own, attributed: false, inheritedRowFilter: true },
            }),
         ),
      ).toBe(false);
      // An inherited gate, or one not proven on the grain.
      expect(
         tableKeepsGates(
            rollup({
               tier: "database",
               gate: { ...own, attributed: false, inheritedRowFilter: true },
            }),
         ),
      ).toBe(false);
      expect(
         tableKeepsGates(rollup({ tier: "database", baseGateProven: false })),
      ).toBe(false);
      expect(
         tableKeepsGates(rollup({ tier: "database", declaredByPersist: true })),
      ).toBe(false);
   });

   it("keeps a persist table's own row-level gate (G3) on either tier, and nothing else of it", () => {
      for (const declaredByPersist of [true, false]) {
         const persist = (t: Partial<GatedTable>) =>
            table({ kind: "persist", declaredByPersist, ...t });
         expect(tableKeepsGates(persist({ tier: "storage" }))).toBe(true);
         expect(tableKeepsGates(persist({ tier: "database" }))).toBe(true);
         for (const gate of [
            { ...OWN_GATE, rowLevel: false },
            { ...OWN_GATE, attributed: false },
            { ...OWN_GATE, inheritedRowFilter: true },
            undefined,
         ]) {
            expect(tableKeepsGates(persist({ gate }))).toBe(false);
         }
      }
   });

   it("keeps no view table's gates, and fails closed on a kind with no row", () => {
      expect(tableKeepsGates(table({ kind: "view" }))).toBe(false);
      expect(
         tableKeepsGates(
            table({ kind: "toString" as unknown as GatedTable["kind"] }),
         ),
      ).toBe(false);
   });

   it("fails closed on a rollup whose base gate was never proven", () => {
      expect(
         tableKeepsGates(
            table({ kind: "rollup", tier: "database", gate: undefined }),
         ),
      ).toBe(false);
   });
});

describe("a rollup over locks reading no row field (g-inh-lock)", () => {
   const LOCKS = { ...OWN_GATE, attributed: false, inheritedRowFilter: true };
   it("is kept on either tier, own or inherited", () => {
      for (const tier of ["database", "storage"] as const)
         for (const gate of [OWN_GATE, LOCKS]) {
            expect(
               tableKeepsGates(
                  table({
                     kind: "rollup",
                     tier,
                     baseGateProven: true,
                     gate: { ...gate, lockOnly: true },
                  }),
               ),
            ).toBe(true);
         }
   });
   it("is not kept without the proof, for a `#@ persist` line, or for an inherited gate that is not lock-only", () => {
      const r = (t: Partial<GatedTable>) =>
         table({ kind: "rollup", baseGateProven: true, ...t });
      const lock = { ...LOCKS, lockOnly: true };
      expect(tableKeepsGates(r({ gate: lock, baseGateProven: false }))).toBe(
         false,
      );
      expect(tableKeepsGates(r({ gate: lock, declaredByPersist: true }))).toBe(
         false,
      );
      expect(tableKeepsGates(r({ gate: { ...LOCKS, lockOnly: false } }))).toBe(
         false,
      );
      expect(tableKeepsGates(r({ gate: LOCKS, tier: "storage" }))).toBe(false);
   });
});

describe("the gate policy at the router", () => {
   const database = [{ tier: "database" as const }];
   // A `storage=` read carries its gate columns' stored types, as the router
   // lists them.
   const exact = { gateColumnTypes: ["BIGINT"] };
   const mixed = [
      { tier: "database" as const },
      { tier: "storage" as const, ...exact },
   ];

   it("never lets the view leg past a gate", () => {
      expect(legMayPassGate("view")).toBe(false);
      expect(answerKeepsGates("view", database)).toBe(false);
      expect(answerKeepsGates("view", mixed)).toBe(false);
   });

   it("keeps a rollup answer only from a database rollup, a storage= one admitted past its base's own gates, or for an entry point of locks alone", () => {
      const own = [{ tier: "storage" as const, ownGateKept: true, ...exact }];
      const other = [{ tier: "storage" as const, ...exact }];
      expect(answerKeepsGates("rollup", own)).toBe(true);
      expect(answerKeepsGates("rollup", other)).toBe(false);
      expect(answerKeepsGates("rollup", [...own, ...other])).toBe(false);
      // An entry point whose gates are locks reading no column.
      const locks = [
         { tier: "storage" as const, gatesReadNoColumn: true, ...exact },
      ];
      expect(answerKeepsGates("rollup", locks)).toBe(true);
      // Never past an inexact or unlisted gate column.
      expect(
         answerKeepsGates("rollup", [
            { ...own[0], gateColumnTypes: ["DOUBLE"] },
         ]),
      ).toBe(false);
      expect(
         answerKeepsGates("rollup", [
            { tier: "storage" as const, ownGateKept: true },
         ]),
      ).toBe(false);
   });

   it("lets the served copy and the rollup leg past, for an answer reading only database tables (G3)", () => {
      expect(legMayPassGate("rollup")).toBe(true);
      expect(legMayPassGate("served")).toBe(true);
      expect(answerKeepsGates("served", database)).toBe(true);
      expect(answerKeepsGates("served", mixed)).toBe(false);
      expect(answerKeepsGates("served", [])).toBe(false);
      expect(answerKeepsGates("rollup", database)).toBe(true);
      expect(answerKeepsGates("rollup", mixed)).toBe(false);
      expect(answerKeepsGates("rollup", [])).toBe(false);
   });

   it("counts a storage= table admitted past its own gate as a G3 table, and no other storage= table, on the served copy and the rollup leg", () => {
      const own = { tier: "storage" as const, ownGateKept: true, ...exact };
      const other = { tier: "storage" as const, ...exact };
      expect(answerKeepsGates("served", [own])).toBe(true);
      expect(answerKeepsGates("served", [own, ...database])).toBe(true);
      // A mixed answer, an own-gate table beside one plan did not admit.
      expect(answerKeepsGates("served", [own, other])).toBe(false);
      expect(answerKeepsGates("served", [other])).toBe(false);
      expect(answerKeepsGates("view", [own])).toBe(false);
      // A `storage=` rollup admitted past its base's own gates (P3/P4).
      expect(answerKeepsGates("rollup", [own])).toBe(true);
      // g-mixed for a `storage=` rollup: a join branch reads the query
      // source's own table there beside a rollup that holds only ungated
      // rows; beside a table proven neither way, it is not kept.
      const ungatedRollup = {
         tier: "storage" as const,
         holdsOnlyUngatedRows: true,
         ...exact,
      };
      expect(answerKeepsGates("rollup", [own, ungatedRollup])).toBe(true);
      expect(answerKeepsGates("rollup", [other, ungatedRollup])).toBe(false);
      expect(answerKeepsGates("rollup", [other])).toBe(false);
   });

   it("L2: keeps no answer whose gate column is stored inexactly", () => {
      const own = (gateColumnTypes?: string[]) => ({
         tier: "storage" as const,
         ownGateKept: true,
         ...(gateColumnTypes ? { gateColumnTypes } : {}),
      });
      for (const inexact of [
         ["DOUBLE"],
         ["BIGINT", "FLOAT"],
         ["REAL"],
         ["HUGEINT"],
         ["UHUGEINT"],
         ["STRUCT(acct DOUBLE, region VARCHAR)"],
      ]) {
         for (const leg of ["served", "rollup", "view"] as const) {
            expect(answerKeepsGates(leg, [own(inexact)])).toBe(false);
         }
         expect(
            answerKeepsGates("served", [
               { tier: "database", gateColumnTypes: inexact },
            ]),
         ).toBe(false);
      }
      // Types that could not be listed: a storage= table keeps nothing, a
      // database table (built in the source's own types) keeps its gate.
      expect(answerKeepsGates("served", [own()])).toBe(false);
      expect(answerKeepsGates("served", database)).toBe(true);
      // Exact types keep it, as before.
      for (const exactTypes of [
         ["BIGINT"],
         ["DECIMAL(38,0)"],
         ["VARCHAR", "DATE", "TIMESTAMP"],
         [],
      ]) {
         expect(answerKeepsGates("served", [own(exactTypes)])).toBe(true);
      }
   });

   it("R-10: keeps a gate over a stored DOUBLE that copies a warehouse double compared as DuckDB compares it, and no other float", () => {
      const read = (
         stored: string,
         upstream: { dialect: string; nativeType: string } | undefined,
      ) => [
         {
            tier: "storage" as const,
            ownGateKept: true,
            gateColumnTypes: ["BIGINT", stored],
            // As the build records it (`gateExact`).
            gateColumnsExactRecorded: gateColumnTypeExact(stored, upstream),
         },
      ];
      const keeps = (
         stored: string,
         upstream: { dialect: string; nativeType: string } | undefined,
      ) => answerKeepsGates("served", read(stored, upstream));
      // Exact: the same 8-byte double, NaN compared alike.
      expect(
         keeps("DOUBLE", { dialect: "snowflake", nativeType: "FLOAT" }),
      ).toBe(true);
      expect(
         keeps("DOUBLE", {
            dialect: "snowflake",
            nativeType: "double precision",
         }),
      ).toBe(true);
      expect(
         keeps("DOUBLE", {
            dialect: "postgres",
            nativeType: "double precision",
         }),
      ).toBe(true);
      expect(keeps("DOUBLE", { dialect: "duckdb", nativeType: "DOUBLE" })).toBe(
         true,
      );
      // Not: BigQuery's FLOAT64 compares NaN false; a 4-byte float rounds a
      // literal live; an exact number or an integer rounds past 2^53; a
      // column the build computed, or whose table was not read, is unknown.
      for (const upstream of [
         { dialect: "standardsql", nativeType: "FLOAT64" },
         { dialect: "postgres", nativeType: "real" },
         { dialect: "duckdb", nativeType: "FLOAT" },
         { dialect: "snowflake", nativeType: "NUMBER(38,2)" },
         { dialect: "snowflake", nativeType: "NUMBER(38,0)" },
         { dialect: "postgres", nativeType: "bigint" },
         { dialect: "postgres", nativeType: "numeric(12,4)" },
         { dialect: "mysql", nativeType: "double" },
         undefined,
      ]) {
         expect({ upstream, kept: keeps("DOUBLE", upstream) }).toEqual({
            upstream,
            kept: false,
         });
      }
      // Stored narrower than the double it copies, or as a 128-bit integer.
      expect(
         keeps("FLOAT", { dialect: "snowflake", nativeType: "FLOAT" }),
      ).toBe(false);
      expect(
         keeps("HUGEINT", { dialect: "snowflake", nativeType: "FLOAT" }),
      ).toBe(false);
      // A struct holding a double is not a copy of one.
      expect(
         keeps("STRUCT(x DOUBLE)", {
            dialect: "snowflake",
            nativeType: "FLOAT",
         }),
      ).toBe(false);
   });

   it("keeps no gate for a served answer that read only storage tables not proven either way", () => {
      expect(answerKeepsGates("served", [{ tier: "storage" }])).toBe(false);
   });

   it("fails closed on a leg with no row", () => {
      const leg = "storage" as unknown as "served";
      expect(legMayPassGate(leg)).toBe(false);
      expect(answerKeepsGates(leg, database)).toBe(false);
   });
});
