// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two wrong answers an inlined join_one gave, end to end on DuckDB. Its
 * build's uniqueness check groups the joined source's key column, read by
 * the joined source's declaration, and passed while the join's live rows
 * matched a parent twice, so the table stored that parent twice:
 *
 *  - a join to a parameterized source invoked with arguments
 *    (`adsp(p is 6)`): the check read the declaration at its default
 *    arguments, whose rows are unique;
 *  - a key compared across types (a bigint key against a double): the
 *    check told two bigints apart that the join, comparing as doubles,
 *    matches to one parent.
 *
 * Each source is now refused (`inline_unsupported`) and answers live. The
 * remedies the refusals name build, and their check reads what the join
 * reads.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const seedSql = [
   `CREATE TABLE orders AS SELECT * FROM (VALUES
      (1, 9007199254740992::DOUBLE), (2, 7::DOUBLE)
    ) AS t(id, k)`,
   `CREATE TABLE spend AS SELECT * FROM (VALUES
      (1, 'a', 5), (1, 'a', 6), (1, 'a', 6)
    ) AS t(id, c, cost)`,
   `CREATE TABLE dkeyed AS SELECT * FROM (VALUES
      (9007199254740992::DECIMAL(38,0), 'first'), (9007199254740993::DECIMAL(38,0), 'second')
    ) AS t(k, label)`,
   `CREATE TABLE keyed AS SELECT * FROM (VALUES
      (9007199254740992::BIGINT, 'first'), (9007199254740993::BIGINT, 'second')
    ) AS t(k, label)`,
];

const JOINED = `##! experimental.parameters
source: adsp(p::number is 5) is duckdb.table('spend') extend { where: cost = p }
source: adsp6 is adsp(p is 6) -> { select: * }
source: keyed is duckdb.table('keyed') extend { primary_key: k }
source: dkeyed is duckdb.table('dkeyed') extend { primary_key: k }

// Built in every scenario, so the companion compiles when orders is refused.
#(materialize) storage="lake"
source: keyed_copy is keyed
`;

/** A scenario of `orders` inlining `j`, joined as `join` declares. */
function scenario(join: string) {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `${JOINED}
#(materialize) storage="lake" inline=["j"]
source: orders is duckdb.table('orders') extend {
  primary_key: id
  ${join}
  measure: order_rows is count()
}
`,
         },
         seedSql,
         materialize: true,
         checkKeys: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });
   return () => fixture;
}

describe("R4: inline= over a join invoked with arguments is refused, and answers live", () => {
   const fixture = scenario("join_one: j is adsp(p is 6) on j.id = id");

   it("is refused, naming the arguments", () => {
      expect(
         fixture().materializeRefusals.map((r) => [r.sourceName, r.reason]),
      ).toEqual([["orders", "inline_unsupported"]]);
      expect(fixture().materializeRefusals[0].message).toMatch(
         /joins `adsp` with arguments \(`p`\)/,
      );
   });

   it("answers live, one row per order (a table storing order 1 twice, once per row of spend at p = 6, counted it twice)", async () => {
      const malloy =
         "run: orders -> { group_by: id; aggregate: order_rows; order_by: id }";
      const run = await fixture().run({
         name: malloy,
         malloy,
         expectLive: true,
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live).toEqual([
         { id: 1, order_rows: 1 },
         { id: 2, order_rows: 1 },
      ]);
   });
});

describe("R4: inline= over a query source over the invocation checks its arguments", () => {
   const fixture = scenario("join_one: j is adsp6 on j.id = id");

   it("plans it, and its check fails on the rows p = 6 keeps", () => {
      expect(fixture().materializeRefusals).toEqual([]);
      expect(Object.keys(fixture().checkFailures)).toEqual(["orders"]);
   });

   it("answers live, equal to live", async () => {
      const malloy =
         "run: orders -> { group_by: id, j.c; aggregate: order_rows; order_by: id }";
      const run = await fixture().run({
         name: malloy,
         malloy,
         expectLive: true,
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });
});

describe("R4: inline= keyed across types (bigint against double) is refused, and answers live", () => {
   const fixture = scenario("join_one: j is keyed on j.k = k");

   it("is refused, naming both types", () => {
      expect(
         fixture().materializeRefusals.map((r) => [r.sourceName, r.reason]),
      ).toEqual([["orders", "inline_unsupported"]]);
      expect(fixture().materializeRefusals[0].message).toContain(
         "compares `j.k` (number, bigint) to `k` (number, float or decimal)",
      );
   });

   it("answers live, one row per order (a table storing order 1 twice, once per bigint it matches as a double, counted it twice)", async () => {
      const malloy =
         "run: orders -> { group_by: id; aggregate: order_rows; order_by: id }";
      const run = await fixture().run({
         name: malloy,
         malloy,
         expectLive: true,
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live).toEqual([
         { id: 1, order_rows: 1 },
         { id: 2, order_rows: 1 },
      ]);
   });
});

describe("R4: inline= keyed decimal against double is refused, and answers live", () => {
   const fixture = scenario("join_one: j is dkeyed on j.k = k");

   it("is refused, as DuckDB records both as float", () => {
      expect(
         fixture().materializeRefusals.map((r) => [r.sourceName, r.reason]),
      ).toEqual([["orders", "inline_unsupported"]]);
      expect(fixture().materializeRefusals[0].message).toContain(
         "compares `j.k` (number, float or decimal) to `k` (number, float or decimal)",
      );
   });

   it("answers live, one row per order (a table storing order 1 twice, once per decimal it matches as a double, counted it twice)", async () => {
      const malloy =
         "run: orders -> { group_by: id; aggregate: order_rows; order_by: id }";
      const run = await fixture().run({
         name: malloy,
         malloy,
         expectLive: true,
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live).toEqual([
         { id: 1, order_rows: 1 },
         { id: 2, order_rows: 1 },
      ]);
   });
});

describe("R4: inline= keyed on a dimension cast to the key's type builds, and serves equal to live", () => {
   const fixture = scenario(
      'dimension: k_big is k::"BIGINT"\n  join_one: j is keyed on j.k = k_big',
   );

   it("plans it, and its check passes", () => {
      expect(fixture().materializeRefusals).toEqual([]);
      expect(fixture().checkFailures).toEqual({});
   });

   it("serves a joined dimension from the table, equal to live", async () => {
      const malloy =
         "run: orders -> { group_by: id, j.label; aggregate: order_rows; order_by: id }";
      const run = await fixture().run({ name: malloy, malloy });
      expect(run.servedVia).toBe("served_copy");
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live).toEqual([
         { id: 1, label: "first", order_rows: 1 },
         { id: 2, label: null, order_rows: 1 },
      ]);
   });
});

// A path of join_manys: the pair table takes each item to meet the orders
// of one key, so an item keyed by a double matching two bigint orders is
// stored under both and its price summed twice.
describe("R4: inline= of a path keyed across types (double against bigint) is refused, and answers live", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `source: options is duckdb.table('options') extend { primary_key: option_id }
source: items is duckdb.table('items') extend {
  primary_key: item_id
  join_many: options on options.item_id = item_id
}

#(materialize) storage="lake" inline=["items.options"]
source: path_orders is duckdb.table('path_orders') extend {
  primary_key: id
  join_many: items on items.order_id = id
}

#(materialize) storage="lake"
source: options_copy is options
`,
         },
         seedSql: [
            `CREATE TABLE path_orders AS SELECT * FROM (VALUES
      (9007199254740992::BIGINT), (9007199254740993::BIGINT)
    ) AS t(id)`,
            `CREATE TABLE items AS SELECT * FROM (VALUES
      (1, 9007199254740992::DOUBLE, 10.0)
    ) AS t(item_id, order_id, price)`,
            `CREATE TABLE options AS SELECT * FROM (VALUES
      (1, 1, 'red')
    ) AS t(option_id, item_id, color)`,
         ],
         materialize: true,
         checkKeys: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   it("is refused, naming both types", () => {
      expect(
         fixture.materializeRefusals.map((r) => [r.sourceName, r.reason]),
      ).toEqual([["path_orders", "inline_unsupported"]]);
      expect(fixture.materializeRefusals[0].message).toContain(
         "compares `items.order_id` (number, float or decimal) to `id` (number, bigint)",
      );
   });

   it("answers live, equal to live", async () => {
      const malloy =
         "run: path_orders -> { aggregate: price_sum is items.price.sum() }";
      const run = await fixture.run({ name: malloy, malloy, expectLive: true });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });
});
