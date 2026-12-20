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
   tier: "database",
   declaredByPersist: false,
   gate: OWN_GATE,
   ...t,
});

describe("the gate policy's rows", () => {
   it("keeps a materialized or pair table's own row-level gate (G3), and no other gate", () => {
      for (const kind of ["materialize", "pair"] as const) {
         expect(tableKeepsGates(table({ kind }))).toBe(true);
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
   });

   it("keeps a rollup's own proven base gate (G3), and no other", () => {
      const own = {
         rowLevel: true,
         attributed: true,
         inheritedRowFilter: false,
      };
      const rollup = (t: Partial<GatedTable>) =>
         table({ kind: "rollup", gate: own, baseGateProven: true, ...t });
      expect(tableKeepsGates(rollup({ tier: "database" }))).toBe(true);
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

   it("keeps a persist table's own row-level gate (G3), and nothing else of it", () => {
      for (const declaredByPersist of [true, false]) {
         const persist = (t: Partial<GatedTable>) =>
            table({ kind: "persist", declaredByPersist, ...t });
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
   it("is kept, own or inherited", () => {
      for (const gate of [OWN_GATE, LOCKS]) {
         expect(
            tableKeepsGates(
               table({
                  kind: "rollup",
                  baseGateProven: true,
                  gate: { ...gate, lockOnly: true },
               }),
            ),
         ).toBe(true);
      }
   });
   it("is not kept without the proof, for a `#(materialize)` line, or for an inherited gate that is not lock-only", () => {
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
      expect(tableKeepsGates(r({ gate: LOCKS }))).toBe(false);
   });
});

describe("the gate policy at the router", () => {
   const database = [{ tier: "database" as const }];
   // A read whose gate columns' stored types the router listed.
   const exact = { gateColumnTypes: ["BIGINT"] };
   const two = [
      { tier: "database" as const },
      { tier: "database" as const, ...exact },
   ];

   it("never lets the view leg past a gate", () => {
      expect(legMayPassGate("view")).toBe(false);
      expect(answerKeepsGates("view", database)).toBe(false);
      expect(answerKeepsGates("view", two)).toBe(false);
   });

   it("lets the served copy and the rollup leg past, for an answer that read at least one table (G3)", () => {
      expect(legMayPassGate("rollup")).toBe(true);
      expect(legMayPassGate("served")).toBe(true);
      expect(answerKeepsGates("served", database)).toBe(true);
      expect(answerKeepsGates("served", two)).toBe(true);
      expect(answerKeepsGates("served", [])).toBe(false);
      expect(answerKeepsGates("rollup", database)).toBe(true);
      expect(answerKeepsGates("rollup", two)).toBe(true);
      expect(answerKeepsGates("rollup", [])).toBe(false);
   });

   it("L2: keeps no answer whose gate column is stored inexactly", () => {
      const read = (gateColumnTypes?: string[]) => ({
         tier: "database" as const,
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
            expect(answerKeepsGates(leg, [read(inexact)])).toBe(false);
         }
         // One inexact read among exact ones.
         expect(answerKeepsGates("served", [...database, read(inexact)])).toBe(
            false,
         );
      }
      // Types that could not be listed: the table is built in the source's
      // own types, so it keeps its gate.
      expect(answerKeepsGates("served", [read()])).toBe(true);
      // Exact types keep it.
      for (const exactTypes of [
         ["BIGINT"],
         ["DECIMAL(38,0)"],
         ["VARCHAR", "DATE", "TIMESTAMP"],
         [],
      ]) {
         expect(answerKeepsGates("served", [read(exactTypes)])).toBe(true);
         expect(answerKeepsGates("rollup", [read(exactTypes)])).toBe(true);
      }
      // A recorded verdict wins over the listed types, either way.
      expect(
         answerKeepsGates("served", [
            { ...read(["DOUBLE"]), gateColumnsExactRecorded: true },
         ]),
      ).toBe(true);
      expect(
         answerKeepsGates("served", [
            { ...read(["BIGINT"]), gateColumnsExactRecorded: false },
         ]),
      ).toBe(false);
   });

   it("R-10: keeps a gate over a stored DOUBLE that copies a warehouse double compared as DuckDB compares it, and no other float", () => {
      const read = (
         stored: string,
         upstream: { dialect: string; nativeType: string } | undefined,
      ) => [
         {
            tier: "database" as const,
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

   it("fails closed on a leg with no row", () => {
      const leg = "storage" as unknown as "served";
      expect(legMayPassGate(leg)).toBe(false);
      expect(answerKeepsGates(leg, database)).toBe(false);
   });
});
