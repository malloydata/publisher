// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { savedTargetPath } from "../core/saved_target";
import {
   managedTextFact,
   type ManagedTextScope,
} from "../connections/managed_catalog_scope";
import type { AuthorSqlFact } from "../model/author_sql_facts";
import { forbiddenSqlRefusal } from "./forbidden_schemas";

const scope = (
   schemas: string[],
   publisherSchemas: string[] = [],
): ManagedTextScope => ({
   schemas: new Set(schemas),
   publisherSchemas: new Set(publisherSchemas),
});

/** A `.sql()` source on `lake` that names `schema`.t, in `definitions`. */
const reads = (schema: string, ...definitions: string[]): AuthorSqlFact => ({
   connection: "lake",
   what: "A .sql() source",
   sql: `SELECT * FROM ${schema}.t`,
   definitions,
   reads: [{ catalog: "", schema, table: "t" }],
});

/** The verdict on a query that reaches every text of `facts`, or those in `reached`. */
const verdict = (
   facts: AuthorSqlFact[],
   now: ManagedTextScope | "not_held",
   reached: Parameters<typeof forbiddenSqlRefusal>[1] = facts,
) => refusal(facts, reached, new Map([["lake", now]]));

const refusal = async (...asked: Parameters<typeof forbiddenSqlRefusal>) => {
   const why = await forbiddenSqlRefusal(...asked);
   return why && "refused" in why ? why.refused : why;
};

describe("forbiddenSqlRefusal", () => {
   it("judges the same text by the schemas it is given", async () => {
      const facts = [reads("sales", "orders")];
      expect(await verdict(facts, scope(["main", "sales"]))).toBeUndefined();
      expect(await verdict(facts, scope(["main"]))).toContain(
         "A .sql() source on managed connection 'lake' names 'sales.t', which it may not",
      );
      expect(await verdict(facts, "not_held")).toBeUndefined();
   });

   it("refuses a minus directly before an argument on a managed connection alone, marked where it is reached or kept", async () => {
      const { minusBeforeArgument: _, ...plain } = reads("main", "orders");
      const marked = { ...plain, minusBeforeArgument: true as const };
      for (const [facts, reached] of [
         [[marked], [marked]],
         [[marked], [plain]],
         [[plain], [marked]],
         [[], [marked]],
      ] as const) {
         expect(
            await verdict([...facts], scope(["main"]), [...reached]),
         ).toContain("a minus directly before an argument");
         expect(
            await verdict([...facts], "not_held", [...reached]),
         ).toBeUndefined();
      }
      expect(await verdict([plain], scope(["main"]))).toBeUndefined();
   });

   it("refuses only a query that reaches the text", async () => {
      expect(
         await verdict([reads("sales", "orders")], scope(["main"]), []),
      ).toBeUndefined();
   });

   it("refuses every query of a file by a text that no definition holds", async () => {
      const ofTheFile = reads("sales");
      const orders = reads("main", "orders");
      const facts = [orders, ofTheFile];
      for (const reached of [[], [orders]]) {
         expect(await verdict(facts, scope(["main"]), reached)).toContain(
            "'sales.t'",
         );
         expect(
            await verdict(facts, scope(["main", "sales"]), reached),
         ).toBeUndefined();
         expect(await verdict(facts, "not_held", reached)).toBeUndefined();
      }
   });

   it("refuses text on a connection that the environment does not have", async () => {
      expect(await refusal([], [reads("main")], new Map())).toBe(
         "A .sql() source is on connection 'lake', which this environment does not have.",
      );
   });

   it("cannot judge text on a connection that does not open, and still refuses for another text", async () => {
      const away = reads("sales", "orders");
      const hr = { ...reads("hr", "orders"), connection: "other" };
      const scopes = new Map<string, ManagedTextScope | "away">([
         ["lake", "away"],
         ["other", scope(["main"])],
      ]);
      expect(await refusal([], [away], scopes)).toEqual({ away: "lake" });
      expect(await refusal([], [hr], scopes)).toContain("'hr.t'");
      expect(await refusal([], [away, hr], scopes)).toContain("'hr.t'");
   });

   it("judges a connection bound to its package's extracts by its schemas alone", async () => {
      const bound = (schemas: string[]): ManagedTextScope => ({
         ...scope(schemas, ["extracts", "other"]),
         extracts: {
            catalog: "dest",
            schema: "extracts",
            targets: new Set(["orders"]),
         },
      });
      const named = (sql: string) => [
         { connection: "lake", what: "A .sql() source", sql },
      ];
      const own = named('SELECT * FROM dest.extracts."addr" AT (VERSION => 3)');
      const sales = named(
         "WITH t AS (SELECT * FROM dest.sales.t) SELECT * FROM t",
      );
      const as = async (texts: typeof own, schemas: string[]) =>
         verdict([], bound(schemas), texts);
      // Its own extracts stay readable whatever schemas the settings leave.
      expect(await as(own, ["main"])).toBeUndefined();
      expect(await as(sales, ["main", "sales"])).toBeUndefined();
      expect(await as(sales, ["main"])).toContain("'dest.sales.t'");
      expect(await as(named("SELECT * FROM lake.sales.t"), ["main"])).toContain(
         "'lake.sales.t'",
      );
      expect(
         await as(named("SELECT * FROM dest.other.t"), ["main", "other"]),
      ).toContain("'dest.other.t'");
      // A save's own read of a target it declares, and no other use of that name.
      const saved = (what: string, path: string) =>
         as(
            [{ connection: "lake", what, sql: `SELECT * FROM ${path}` }],
            ["main"],
         );
      const target = savedTargetPath("orders");
      expect(await saved("A .table() source", target)).toBeUndefined();
      for (const [what, path] of [
         ["A .table() source", savedTargetPath("other")],
         ["A .table() source", `${target}.orders`],
         ["A .sql() source", target],
         ["A raw SQL expression", `${target}.orders`],
      ]) {
         expect(await saved(what, path)).toContain("extract target");
      }
   });

   it("parses a reached text that has no fact", async () => {
      const text = {
         connection: "lake",
         what: "A raw SQL expression",
         sql: "SELECT (SELECT max(id) FROM sales.t)",
      };
      expect(await verdict([], scope(["main"]), [text])).toContain("'sales.t'");
      expect(await verdict([], scope(["sales"]), [text])).toBeUndefined();
   });

   it("refuses a schema a storage destination writes into, also where it is readable", async () => {
      expect(
         await verdict(
            [reads("extracts", "orders")],
            scope(["main", "extracts"], ["extracts"]),
         ),
      ).toStartWith("extract-read-out-of-scope: ");
   });

   it("refuses text no parser read, on a managed connection only", async () => {
      const facts = [{ ...reads("main", "orders"), reads: null }];
      expect(await verdict(facts, scope(["main"]))).toContain(
         "SQL it cannot read as a SELECT",
      );
      expect(await verdict(facts, "not_held")).toBeUndefined();
   });

   it("refuses what no managed connection may name, whatever its schemas, and any table at a version", async () => {
      for (const [sql, named] of [
         ["SELECT * FROM read_csv('x.csv')", "the table function 'read_csv'"],
         ["SELECT * FROM (DESCRIBE t)", "a DESCRIBE, SHOW or SUMMARIZE"],
         [
            "SELECT * FROM t WHERE duckdb_api() = ''",
            "the function 'duckdb_api'",
         ],
         [
            "SELECT * FROM main.t AT (VERSION => 3)",
            "'main.t' at another version",
         ],
         ["SELECT * FROM duckdb_tables", "'duckdb_tables'"],
         ["SELECT * FROM other.main.t", "'other.main.t'"],
      ]) {
         const fact = {
            ...reads("main", "orders"),
            reads: (await managedTextFact("lake", "", sql)).reads,
            sql,
            definitions: ["orders"],
         };
         expect([sql, await verdict([fact], scope(["main"]))]).toEqual([
            sql,
            expect.stringContaining(named),
         ]);
      }
   });

   it("matches names as DuckDB does, in any case", async () => {
      const scopes = new Map([["Lake", scope(["main", "sales"])]]);
      for (const sql of [
         "SELECT * FROM LAKE.Main.T",
         "SELECT * FROM lake.t",
         "WITH x AS (SELECT * FROM Sales.t) SELECT * FROM x",
      ]) {
         const text = { connection: "Lake", what: "A .sql() source", sql };
         expect([sql, await refusal([], [text], scopes)]).toEqual([
            sql,
            undefined,
         ]);
      }
   });
});
