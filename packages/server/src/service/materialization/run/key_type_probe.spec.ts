// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every way a key type probe can go unread fails closed: an undescribed or
 * incomplete probe never reads as two exact types, an inline plan with no
 * compiled probe never builds, a grain join check whose probe is unread
 * records nothing rather than counting, and a probe that does not compile
 * leaves the grain join unchecked.
 */

import { describe, expect, it } from "bun:test";
import type { Connection } from "@malloydata/malloy";
import type { SourceJoin } from "../text/source_map";
import type {
   GrainJoinKeyCheck,
   MaterializePlan,
   RollupVariantPlan,
} from "../domain/table_plans";
import { mixedKeyTypes } from "./key_type_probe";
import {
   assertInlinedJoinsUnique,
   InlinedJoinKeyTypeError,
   runGrainJoinKeyCheck,
} from "./inline_uniqueness";
import { compileGrainJoinKeyChecks } from "../plan/rollup_compile";

/** A connection whose DESCRIBE answers `columns` (or throws), and whose every other statement finds no row. */
function connection(columns: Record<string, string> | "throws") {
   const statements: string[] = [];
   return {
      statements,
      runSQL: async (sql: string) => {
         statements.push(sql);
         if (sql.startsWith("DESCRIBE")) {
            if (columns === "throws") throw new Error("no describe");
            return {
               rows: Object.entries(columns).map(([name, type]) => ({
                  column_name: name,
                  column_type: type,
               })),
               totalRows: 0,
            };
         }
         return { rows: [], totalRows: 0 };
      },
   } as unknown as {
      statements: string[];
   } & Pick<Connection, "runSQL">;
}

describe("mixedKeyTypes", () => {
   it("finds one HUGEINT and one UHUGEINT, and nothing for one type", async () => {
      expect(
         await mixedKeyTypes(
            connection({ k0_joined: "HUGEINT", k0_joining: "UHUGEINT" }),
            "SELECT 1",
            1,
         ),
      ).toEqual({ index: 0, types: ["HUGEINT", "UHUGEINT"] });
      expect(
         await mixedKeyTypes(
            connection({ k0_joined: "HUGEINT", k0_joining: "HUGEINT" }),
            "SELECT 1",
            1,
         ),
      ).toBeUndefined();
   });

   it("reads a probe missing a key's column as unread, never as exact", async () => {
      expect(
         await mixedKeyTypes(
            connection({
               k0_joined: "BIGINT",
               k0_joining: "BIGINT",
               k1_joined: "HUGEINT",
            }),
            "SELECT 1",
            2,
         ),
      ).toBe("unread");
   });

   it("reads a describe that fails as unread", async () => {
      expect(await mixedKeyTypes(connection("throws"), "SELECT 1", 1)).toBe(
         "unread",
      );
   });
});

describe("an inlined join's key type probe at build", () => {
   it("fails the build when the plan's probe was never compiled", async () => {
      const plan = {
         sourceName: "o",
         keyTypeProbe: {
            queryName: "o__mat__key_types",
            keys: [
               { join: "j", column: "k", joined: ["j", "k"], joining: ["k"] },
            ],
         },
      } as unknown as MaterializePlan;
      const c = connection({});
      await expect(assertInlinedJoinsUnique(plan, c)).rejects.toBeInstanceOf(
         InlinedJoinKeyTypeError,
      );
      expect(c.statements).toEqual([]);
   });
});

describe("a grain join key check with a key type probe", () => {
   const check: GrainJoinKeyCheck = {
      join: "carriers",
      sourceID: "carriers@x",
      keyColumn: "code",
      connectionName: undefined,
      sql: "SELECT code FROM carriers GROUP BY 1 HAVING count(*) > 1",
      keyTypesSql: "SELECT 1",
   };

   it("records nothing when its probe is unread, and never runs the count", async () => {
      const c = connection("throws");
      expect(await runGrainJoinKeyCheck(check, c)).toBeUndefined();
      expect(c.statements).toEqual(["DESCRIBE SELECT * FROM (SELECT 1)"]);
   });

   it("records the key repeated for a mixed pair, without counting", async () => {
      const c = connection({ k0_joined: "HUGEINT", k0_joining: "UHUGEINT" });
      expect(await runGrainJoinKeyCheck(check, c)).toEqual({
         keyColumn: "code",
         unique: false,
      });
      expect(c.statements.length).toBe(1);
   });
});

describe("compiling a grain join key check's probe", () => {
   const bigint = { type: "number", numberType: "bigint" };
   const join = {
      name: "carriers",
      relationship: "one",
      sourceID: "carriers@x",
      arguments: {},
      keyColumn: "code",
      keySides: {
         joined: bigint,
         joining: { label: { field: "ck" }, type: bigint },
      },
   } as unknown as SourceJoin;
   const plan = () =>
      ({
         variant: true,
         rollupSourceName: "orders_rollup",
         baseSourceID: "orders@x",
         joinOneGrain: [{ join: "carriers", grain: ["carriers.name"] }],
      }) as unknown as RollupVariantPlan;
   const source = (
      name: string,
      compile: (text: string) => Promise<string>,
   ) => ({
      name,
      connectionName: "duckdb",
      reads: () => [`${name}@x`],
      declaration: { dialect: "duckdb" },
      compile,
   });
   const joined = source("carriers", async () => "SELECT check");

   it("pushes no check when the probe does not compile", async () => {
      const p = plan();
      await compileGrainJoinKeyChecks(
         [p],
         () => [join],
         (id) =>
            id === "carriers@x"
               ? joined
               : source("orders", async () => {
                    throw new Error("does not compile");
                 }),
         new Set(),
      );
      expect(p.grainJoinKeyChecks).toBeUndefined();
   });

   it("pushes no check when no model names the base", async () => {
      const p = plan();
      await compileGrainJoinKeyChecks(
         [p],
         () => [join],
         (id) => (id === "carriers@x" ? joined : undefined),
         new Set(),
      );
      expect(p.grainJoinKeyChecks).toBeUndefined();
   });

   it("pushes no check when the joined source records no dialect", async () => {
      const p = plan();
      await compileGrainJoinKeyChecks(
         [p],
         () => [join],
         (id) =>
            id === "carriers@x"
               ? { ...joined, declaration: {} }
               : source("orders", async () => "SELECT probe"),
         new Set(),
      );
      expect(p.grainJoinKeyChecks).toBeUndefined();
   });

   it("pushes the check with its probe when both compile", async () => {
      const p = plan();
      await compileGrainJoinKeyChecks(
         [p],
         () => [join],
         (id) =>
            id === "carriers@x"
               ? joined
               : source("orders", async () => "SELECT probe"),
         new Set(),
      );
      expect(p.grainJoinKeyChecks).toEqual([
         {
            join: "carriers",
            sourceID: "carriers@x",
            keyColumn: "code",
            connectionName: "duckdb",
            sql: "SELECT check",
            keyTypesSql: "SELECT probe",
         },
      ]);
   });
});
