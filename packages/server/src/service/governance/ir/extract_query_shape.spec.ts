// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { extractColumnShapes } from "./extract_query_shape";

const MODEL = `
source: customers is duckdb.table('xc_customers')
source: orders is duckdb.table('xc_orders') extend {
  rename: amt is amount
  dimension: amt2 is amt
  dimension: doubled is amt * 2
  measure: total is amt.sum()
  measure: total_again is total
  measure: big_total is amt.sum() { where: id > 1 }
  measure: mean is amt.avg()
  join_one: customers on customers.id = account_id
}
source: by_sql is duckdb.sql("SELECT 1::DECIMAL(12,2) AS v")
query: projection is orders -> { select: id, amt, amt2, doubled, customers.name }
query: nested is orders -> { select: tags, rec }
query: aggregates is orders -> {
  group_by: account_id
  aggregate: total, total_again, big_total, mean, mx is max(amt2), n is count(),
    joined is customers.credit.sum(), expr is sum(amt * 2)
}
query: staged is orders -> { group_by: account_id; aggregate: total } -> { select: total, t2 is total, t3 is total * 2 }
query: over_sql is by_sql -> { aggregate: s is v.sum(); group_by: v }
query: windowed is orders -> {
  group_by: account_id, amt
  calculate: next_amt is lead(amt) { order_by: amt }, doubled_next is lead(amt) * 2,
    rounded_next is round(lead(amt), 1), ranked is rank(),
    spread is lead(amt) - lag(amt)
}
`;

let duckdb: DuckDBConnection;
let runtime: SingleConnectionRuntime;

beforeAll(async () => {
   duckdb = new DuckDBConnection("duckdb", ":memory:");
   await duckdb.runSQL(
      "CREATE OR REPLACE TABLE xc_customers (id BIGINT, name VARCHAR, credit DECIMAL(10,3))",
   );
   await duckdb.runSQL(
      "CREATE OR REPLACE TABLE xc_orders (id BIGINT, account_id BIGINT, amount DECIMAL(12,2), tags VARCHAR[], rec STRUCT(a INTEGER))",
   );
   runtime = new SingleConnectionRuntime({ connection: duckdb } as never);
});

afterAll(async () => {
   await duckdb.close();
});

async function shapes(query: string) {
   const prepared = await runtime
      .loadModel(MODEL)
      .loadQueryByName(query)
      .getPreparedQuery();
   return Object.fromEntries(
      extractColumnShapes(prepared).map((s) => [s.name, s]),
   );
}

const ORDERS = { kind: "table", tablePath: "xc_orders" } as const;

describe("extractColumnShapes", () => {
   it("reads an array or record column as a projection of its own column", async () => {
      const s = await shapes("nested");
      expect(s.tags.projection).toEqual({ ...ORDERS, column: "tags" });
      expect(s.rec.projection).toEqual({ ...ORDERS, column: "rec" });
   });

   it("reads a projection through renames, reference dimensions and joins, and not through arithmetic", async () => {
      const s = await shapes("projection");
      expect(s.id.projection).toEqual({ ...ORDERS, column: "id" });
      expect(s.amt.projection).toEqual({ ...ORDERS, column: "amount" });
      expect(s.amt2.projection).toEqual({ ...ORDERS, column: "amount" });
      expect(s.doubled.projection).toBeUndefined();
      expect(s.doubled.aggregate).toBeUndefined();
      expect(s.name.projection).toEqual({
         kind: "table",
         tablePath: "xc_customers",
         column: "name",
      });
   });

   it("reads each aggregate's function and the column it aggregates", async () => {
      const s = await shapes("aggregates");
      const amount = { ...ORDERS, column: "amount" };
      expect(s.total.aggregate).toEqual({ fn: "sum", operand: amount });
      expect(s.total.code).toBe("amt.sum()");
      expect(s.total_again.aggregate).toEqual({ fn: "sum", operand: amount });
      expect(s.big_total.aggregate).toEqual({ fn: "sum", operand: amount });
      expect(s.mean.aggregate).toEqual({ fn: "avg", operand: amount });
      expect(s.mx.aggregate).toEqual({ fn: "max", operand: amount });
      expect(s.mx.code).toBe("max(amt2)");
      expect(s.n.aggregate?.fn).toBe("count");
      expect(s.n.aggregate?.operand).toBeUndefined();
      expect(s.joined.aggregate).toEqual({
         fn: "sum",
         operand: {
            kind: "table",
            tablePath: "xc_customers",
            column: "credit",
         },
      });
      expect(s.expr.aggregate).toEqual({ fn: "sum" });
      expect(s.account_id.projection).toEqual({
         ...ORDERS,
         column: "account_id",
      });
   });

   it("follows a later stage's plain reference to the earlier stage, and nothing else", async () => {
      const s = await shapes("staged");
      const amount = { ...ORDERS, column: "amount" };
      expect(s.total.aggregate).toEqual({ fn: "sum", operand: amount });
      expect(s.t2.aggregate).toEqual({ fn: "sum", operand: amount });
      expect(s.t3.aggregate).toBeUndefined();
      expect(s.t3.projection).toBeUndefined();
   });

   it("reads a calculate: output as a window calculation, naming the window function it calls, inside another expression or not", async () => {
      const s = await shapes("windowed");
      expect(s.next_amt).toEqual({
         name: "next_amt",
         code: "lead(amt) { order_by: amt }",
         calculation: { functions: ["lead"] },
      });
      expect(s.doubled_next).toEqual({
         name: "doubled_next",
         code: "lead(amt) * 2",
         calculation: { functions: ["lead"], wrapped: true },
      });
      expect(s.rounded_next.calculation).toEqual({
         functions: ["lead"],
         wrapped: true,
      });
      expect(s.spread.calculation).toEqual({
         functions: ["lead", "lag"],
         wrapped: true,
      });
      expect(s.ranked.calculation).toEqual({ functions: ["rank"] });
      expect(s.amt.calculation).toBeUndefined();
   });

   it("reads a SQL source's column as SQL", async () => {
      const s = await shapes("over_sql");
      expect(s.s.aggregate?.operand).toEqual({
         kind: "sql",
         sql: "SELECT 1::DECIMAL(12,2) AS v",
         column: "v",
      });
      expect(s.v.projection?.kind).toBe("sql");
   });

   it("reads nothing from a value that is not a prepared query", () => {
      expect(extractColumnShapes(undefined)).toEqual([]);
      expect(extractColumnShapes({ _query: { pipeline: [] } })).toEqual([]);
   });
});
