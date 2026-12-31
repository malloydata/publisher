// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An inlined join keyed on DuckDB's `HUGEINT` against `UHUGEINT`, end to
 * end. Malloy records both as a `bigint` number, so the plan's type rule
 * passes them, and DuckDB's `=` compares the pair as DOUBLE: the joined keys
 * 9007199254740992 and 9007199254740993 both equal the other side's
 * 9007199254740992. The uniqueness check groups the joined key in its own
 * type and passed, so the table stored that source row twice and counted it
 * twice (5 orders served, 4 live).
 *
 * A build now describes both sides' native types and fails on that pair
 * (`inlined_join_not_unique`); the source answers live. Keys of one 128-bit
 * type, and a dimension casting one side to the other's type, build and
 * serve equal to live. A pair table's join_many keyed so is refused too.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const HUGE_MAX = "170141183460469231731687303715884105727";
const ABOVE_HUGE_MAX = "170141183460469231731687303715884105728";
const UHUGE_MAX = "340282366920938463463374607431768211455";

const seedSql = [
   // Below 2^53 (fits both), at 2^53, above the signed 128-bit maximum
   // (only UHUGEINT holds it), and the unsigned maximum.
   `CREATE TABLE uorders AS SELECT * FROM (VALUES
      (1, 9007199254740992::UHUGEINT),
      (2, ${ABOVE_HUGE_MAX}::UHUGEINT),
      (3, 5::UHUGEINT),
      (4, ${UHUGE_MAX}::UHUGEINT)
    ) AS t(id, k)`,
   // Two keys one DOUBLE apart, the signed maximum, and a negative key
   // (only HUGEINT holds it).
   `CREATE TABLE hkeyed AS SELECT * FROM (VALUES
      (9007199254740992::HUGEINT, 'a'), (9007199254740993::HUGEINT, 'b'),
      (${HUGE_MAX}::HUGEINT, 'max'), (-1::HUGEINT, 'neg'), (5::HUGEINT, 'five')
    ) AS t(k, label)`,
   `CREATE TABLE horders AS SELECT * FROM (VALUES
      (1, 9007199254740992::HUGEINT), (2, -1::HUGEINT),
      (3, ${HUGE_MAX}::HUGEINT), (4, 5::HUGEINT)
    ) AS t(id, k)`,
   `CREATE TABLE ukeyed AS SELECT * FROM (VALUES
      (9007199254740992::UHUGEINT, 'a'), (9007199254740993::UHUGEINT, 'b'),
      (${ABOVE_HUGE_MAX}::UHUGEINT, 'above'), (5::UHUGEINT, 'five')
    ) AS t(k, label)`,
   // UHUGEINT keys that fit HUGEINT, for the cast remedy.
   `CREATE TABLE ufit AS SELECT * FROM (VALUES
      (1, 9007199254740992::UHUGEINT), (2, ${HUGE_MAX}::UHUGEINT), (3, 5::UHUGEINT)
    ) AS t(id, k)`,
];

const JOINED = `source: hkeyed is duckdb.table('hkeyed') extend { primary_key: k }
source: ukeyed is duckdb.table('ukeyed') extend { primary_key: k }
`;

/** A scenario of `o` over `table` inlining `j`, joined as `join` declares. */
function scenario(table: string, join: string) {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `${JOINED}
#(materialize) inline=["j"]
source: o is duckdb.table('${table}') extend {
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

const COUNT = "run: o -> { aggregate: order_rows }";
const BY_LABEL =
   "run: o -> { group_by: id, j.label; aggregate: order_rows; order_by: id, label }";

for (const [table, joined, joinedType, otherType] of [
   ["uorders", "hkeyed", "HUGEINT", "UHUGEINT"],
   ["horders", "ukeyed", "UHUGEINT", "HUGEINT"],
] as const) {
   describe(`R4: inline= keyed ${joinedType} against ${otherType} is not built, and answers live`, () => {
      const fixture = scenario(table, `join_one: j is ${joined} on j.k = k`);

      it("fails its build, naming both native types", () => {
         expect(fixture().materializeRefusals).toEqual([]);
         expect(fixture().checkFailures.o).toContain(
            `whose key 'j.k' is a ${joinedType} compared to a ${otherType}, which DuckDB compares as DOUBLE`,
         );
      });

      it("answers live, each order once (a table storing order 1 once per key it matches as a DOUBLE counted it twice)", async () => {
         const run = await fixture().run({
            name: COUNT,
            malloy: COUNT,
            expectLive: true,
         });
         expect(rowDifference(run.live, run.served)).toBeUndefined();
         expect(run.live).toEqual([{ order_rows: 4 }]);
      });

      it("answers the joined labels live, equal to live", async () => {
         const run = await fixture().run({
            name: BY_LABEL,
            malloy: BY_LABEL,
            expectLive: true,
         });
         expect(rowDifference(run.live, run.served)).toBeUndefined();
      });
   });
}

describe("R4: inline= keyed HUGEINT against HUGEINT builds, and serves keys one apart past 2^53 equal to live", () => {
   const fixture = scenario("horders", "join_one: j is hkeyed on j.k = k");

   it("builds, and its checks pass", () => {
      expect(fixture().materializeRefusals).toEqual([]);
      expect(fixture().checkFailures).toEqual({});
   });

   it("serves the joined labels from the table, equal to live", async () => {
      const run = await fixture().run({ name: BY_LABEL, malloy: BY_LABEL });
      expect(run.servedVia).toBe("served_copy");
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live).toEqual([
         { id: 1, label: "a", order_rows: 1 },
         { id: 2, label: "neg", order_rows: 1 },
         { id: 3, label: "max", order_rows: 1 },
         { id: 4, label: "five", order_rows: 1 },
      ]);
   });
});

describe("R4: inline= keyed on a dimension casting UHUGEINT to HUGEINT builds, and serves equal to live", () => {
   const fixture = scenario(
      "ufit",
      'dimension: k_h is k::"HUGEINT"\n  join_one: j is hkeyed on j.k = k_h',
   );

   it("builds, and its checks pass", () => {
      expect(fixture().materializeRefusals).toEqual([]);
      expect(fixture().checkFailures).toEqual({});
   });

   it("serves the joined labels from the table, equal to live", async () => {
      const run = await fixture().run({ name: BY_LABEL, malloy: BY_LABEL });
      expect(run.servedVia).toBe("served_copy");
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live).toEqual([
         { id: 1, label: "a", order_rows: 1 },
         { id: 2, label: "max", order_rows: 1 },
         { id: 3, label: "five", order_rows: 1 },
      ]);
   });
});

// A path of join_manys: the pair table takes each item to meet the orders of
// one key, so an item keyed by a UHUGEINT matching two HUGEINT orders as a
// DOUBLE would be stored under both and its price summed twice.
describe("R4: inline= of a path keyed UHUGEINT against HUGEINT is not built, and answers live", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `source: options is duckdb.table('options') extend { primary_key: option_id }
source: items is duckdb.table('items') extend {
  primary_key: item_id
  join_many: options on options.item_id = item_id
}

#(materialize) inline=["items.options"]
source: path_orders is duckdb.table('path_orders') extend {
  primary_key: id
  join_many: items on items.order_id = id
}
`,
         },
         seedSql: [
            `CREATE TABLE path_orders AS SELECT * FROM (VALUES
      (9007199254740992::HUGEINT), (9007199254740993::HUGEINT)
    ) AS t(id)`,
            `CREATE TABLE items AS SELECT * FROM (VALUES
      (1, 9007199254740992::UHUGEINT, 10.0)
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

   it("fails its build, naming the path's key and both native types", () => {
      expect(fixture.materializeRefusals).toEqual([]);
      expect(fixture.checkFailures.path_orders).toContain(
         "whose key 'items.order_id' is a UHUGEINT compared to a HUGEINT",
      );
   });

   it("answers live, equal to live", async () => {
      const malloy =
         "run: path_orders -> { aggregate: price_sum is items.price.sum() }";
      const run = await fixture.run({ name: malloy, malloy, expectLive: true });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });
});

// An extension table, built over its parent's table: its key type probe sits
// in its chain level's file, which the companion imports it from.
describe("R4: inline= keyed HUGEINT against UHUGEINT on an extension table is not built, and answers live", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `${JOINED}
#(materialize)
source: base is duckdb.table('uorders') extend { primary_key: id }

#(materialize) inline=["j"]
source: o is base extend {
  join_one: j is hkeyed on j.k = k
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

   it("builds over its parent's table, and fails its build naming both native types", () => {
      expect(fixture.buildReads.o).toEqual(["base"]);
      expect(fixture.checkFailures.o).toContain(
         "whose key 'j.k' is a HUGEINT compared to a UHUGEINT",
      );
   });

   it("answers live, each order once", async () => {
      const run = await fixture.run({
         name: COUNT,
         malloy: COUNT,
         expectLive: true,
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live).toEqual([{ order_rows: 4 }]);
   });
});
