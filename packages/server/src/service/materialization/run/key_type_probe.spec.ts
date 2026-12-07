// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every way a key type probe can go unread fails closed: an undescribed or
 * incomplete probe never reads as two exact types, an inline plan with no
 * compiled probe never builds, a grain join check whose probe is unread
 * records nothing rather than counting, a probe that does not compile
 * leaves the grain join unchecked, and a join to a rollup whose key type
 * probe is unread or uncompiled records no type, so it answers live.
 */

import { describe, expect, it } from "bun:test";
import type { Connection } from "@malloydata/malloy";
import type { SourceJoin } from "../text/source_map";
import type {
   GrainJoinKeyCheck,
   MaterializePlan,
   RollupVariantPlan,
} from "../domain/table_plans";
import { joiningKeyType, mixedKeyTypes } from "./key_type_probe";
import { joiningFieldIdentity } from "../domain/key_type_probe";
import {
   assertInlinedJoinsUnique,
   InlinedJoinKeyTypeError,
   runGrainJoinKeyCheck,
} from "./inline_uniqueness";
import {
   compileGrainJoinKeyChecks,
   compileJoinKeyTypeProbes,
} from "../plan/rollup_compile";
import type { JoinKeyTypeNeed } from "../plan/rollup_plan";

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

describe("joiningKeyType", () => {
   it("reads the joining side's native type, upper case", async () => {
      expect(
         await joiningKeyType(
            connection({ k0_joined: "HUGEINT", k0_joining: "uhugeint" }),
            "SELECT 1",
         ),
      ).toBe("UHUGEINT");
   });

   it("reads a describe that fails, or misses the column, as unread", async () => {
      expect(await joiningKeyType(connection("throws"), "SELECT 1")).toBe(
         "unread",
      );
      expect(
         await joiningKeyType(connection({ k0_joined: "HUGEINT" }), "SELECT 1"),
      ).toBe("unread");
   });
});

describe("compiling a join to a rollup's key type probe", () => {
   const plan = () =>
      ({
         variant: true,
         baseSourceID: "segments@m.malloy",
         rollupSourceName: "segments__rollup",
      }) as unknown as RollupVariantPlan;
   const need = (over: Partial<JoinKeyTypeNeed> = {}): JoinKeyTypeNeed => ({
      sourceID: "flights@m.malloy",
      name: "flights",
      connectionName: "duckdb",
      dialect: "duckdb",
      join: "segments",
      joinedSourceID: "segments@m.malloy",
      joinKeyColumn: "flight_id",
      joiningField: "id",
      joiningIdentity: "id-identity",
      ...over,
   });

   it("compiles both sides of the key over the joining source, once per join", async () => {
      const texts: string[] = [];
      const p = plan();
      await compileJoinKeyTypeProbes(
         [p],
         [need(), need()].map((n) => ({
            need: n,
            compile: async (text: string) => {
               texts.push(text);
               return "SELECT probe";
            },
         })),
      );
      expect(texts).toHaveLength(1);
      expect(texts).toEqual([
         "run: flights -> {\n  select:\n    k0_joined is `segments`.`flight_id`\n    k0_joining is `id`\n}",
      ]);
      expect(p.joinKeyTypeProbes).toEqual([
         {
            sourceID: "flights@m.malloy",
            join: "segments",
            keyColumn: "flight_id",
            joiningField: "id",
            joiningIdentity: "id-identity",
            connectionName: "duckdb",
            sql: "SELECT probe",
         },
         {
            sourceID: "flights@m.malloy",
            join: "segments",
            keyColumn: "flight_id",
            joiningField: "id",
            joiningIdentity: "id-identity",
            connectionName: "duckdb",
            sql: "SELECT probe",
         },
      ]);
   });

   it("probes no join to another source, on a dialect that compares every integer pair exactly, or with no dialect recorded", async () => {
      const p = plan();
      await compileJoinKeyTypeProbes(
         [p],
         [
            need({ joinedSourceID: "other@m.malloy" }),
            need({ dialect: "postgres" }),
            need({ dialect: undefined }),
         ].map((n) => ({ need: n, compile: async () => "SELECT probe" })),
      );
      expect(p.joinKeyTypeProbes).toBeUndefined();
   });

   it("leaves no probe when it does not compile", async () => {
      const p = plan();
      await compileJoinKeyTypeProbes(
         [p],
         [
            {
               need: need(),
               compile: async () => {
                  throw new Error("does not compile");
               },
            },
         ],
      );
      expect(p.joinKeyTypeProbes).toBeUndefined();
   });
});

const TABLE_A = { type: "table", connection: "duckdb", tablePath: "a" };

describe("joiningFieldIdentity", () => {
   const def = (fields: unknown[], relation: object = TABLE_A) => ({
      ...relation,
      fields,
   });
   const column = { name: "id", type: "number", numberType: "bigint" };
   const dim = (path: string[]) => ({
      name: "id",
      type: "number",
      numberType: "bigint",
      e: { node: "field", path, location: { line: 1 } },
      location: { line: 1 },
   });

   it("is the same for one definition, whatever its locations or key order", () => {
      const usedAt = (url: string) => ({
         fieldUsage: [{ path: ["h_id"], at: { url } }],
      });
      expect(
         joiningFieldIdentity(
            def([
               {
                  ...dim(["h_id"]),
                  refSummary: usedAt("internal://loadModel/a"),
               },
            ]),
            "id",
         ),
      ).toBe(
         joiningFieldIdentity(
            def([
               {
                  ...dim(["h_id"]),
                  location: { url: "internal://loadModel/b", line: 9 },
                  refSummary: usedAt("internal://loadModel/b"),
               },
            ]),
            "id",
         ),
      );
   });

   it("differs when the field computes something else, or is another field", () => {
      const h = joiningFieldIdentity(def([dim(["h_id"])]), "id");
      expect(joiningFieldIdentity(def([dim(["u_id"])]), "id")).not.toBe(h);
      expect(joiningFieldIdentity(def([column]), "id")).not.toBe(h);
      expect(
         joiningFieldIdentity(def([{ ...column, name: "alt" }]), "alt"),
      ).not.toBe(joiningFieldIdentity(def([column]), "id"));
   });

   it("differs when the source reads another table, SQL or connection", () => {
      const a = joiningFieldIdentity(def([column]), "id");
      for (const relation of [
         { ...TABLE_A, tablePath: "b" },
         { ...TABLE_A, connection: "other" },
         { type: "sql_select", connection: "duckdb", selectStr: "SELECT 1" },
      ]) {
         expect(joiningFieldIdentity(def([column], relation), "id")).not.toBe(
            a,
         );
      }
      expect(
         joiningFieldIdentity(
            def([column], {
               type: "sql_select",
               connection: "duckdb",
               selectStr: "SELECT 2",
            }),
            "id",
         ),
      ).not.toBe(
         joiningFieldIdentity(
            def([column], {
               type: "sql_select",
               connection: "duckdb",
               selectStr: "SELECT 1",
            }),
            "id",
         ),
      );
   });

   it("is undefined for a source read from a relation other than a table or SQL", () => {
      expect(
         joiningFieldIdentity(def([column], { type: "query_source" }), "id"),
      ).toBeUndefined();
   });

   it("is undefined for a field the source does not declare", () => {
      expect(joiningFieldIdentity(def([column]), "other")).toBeUndefined();
      expect(joiningFieldIdentity(undefined, "id")).toBeUndefined();
   });
});
