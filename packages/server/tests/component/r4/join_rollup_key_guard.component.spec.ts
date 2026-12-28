// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Three wrong answers a `#(rollup)` gave, end to end on DuckDB (database
 * tier). A rollup is built over its source as declared, so at its
 * parameters' defaults, and holds one row per value of its grain in that
 * column's own type:
 *
 *  - a join to the rolled-up source invoked with arguments
 *    (`segs(k is 'q')`): the join-to-rollup variant joined the rollup by name
 *    and dropped the arguments, so it read the rows at `k = 'p'`;
 *  - a source that extends an invocation of the rolled-up source
 *    (`source: segq is segs(k is 'q') extend { … }`): the rollup's read
 *    through an extension answered it from the same rows;
 *  - a join keyed across types (the query source's BIGINT key against the
 *    joined source's DOUBLE column): the rollup's one row per DOUBLE value
 *    met the parent rows the join does not, as live converts each BIGINT to
 *    a DOUBLE before comparing.
 *
 * Each now answers live, by #2160's rules (`argumentsOtherThanDefaults`,
 * `keyTypeProblem`): the joins as `COUNT_SEMANTICS`, the extension as
 * `GRAIN_TOO_COARSE` (other rows, as a `where:` of its own). A join with no
 * arguments or with the defaults written out, a key of exactly one type, and
 * the type refusal's remedy (a dimension that casts one side) still serve
 * from the rollup.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
   type R4Run,
} from "./harness";

/** A served run read a rollup and answered as live did. */
function expectServedFromRollup(run: R4Run): void {
   expect(rowDifference(run.live, run.served)).toBeUndefined();
   expect(run.servedBy?.kind).toBe("rollup");
}

/** Live answered, equal to live. */
function expectLive(run: R4Run): void {
   // Rows first: a guard that lets a wrong answer through shows here.
   expect(rowDifference(run.live, run.served)).toBeUndefined();
   expect(run.servedBy?.kind).not.toBe("rollup");
}

/** The rollup reasons, and their details, the path report gives for `malloy`. */
async function reasonsOf(
   fixture: R4Fixture,
   malloy: string,
): Promise<{ reason?: string; detail?: string }[]> {
   fixture.setBindings(fixture.bindings);
   const { path } = await fixture.runAsIs(malloy);
   return (path?.considered ?? [])
      .filter((c) => c.kind === "rollup")
      .map((c) => ({
         reason: c.reason,
         detail: (c as { detail?: string }).detail,
      }));
}

describe("R4: a rollup's source invoked with arguments answers live", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `##! experimental.parameters
source: segs(k::string is 'p') is duckdb.table('segs_raw') extend {
  primary_key: seg_id
  where: kind = k
  #(rollup) grain=["flight_id"]
  measure: seg_miles is miles.sum()
}

source: flights is duckdb.table('flights_raw') extend {
  primary_key: id
  join_many: segments is segs(k is 'q') on segments.flight_id = id
}

source: plain_flights is duckdb.table('flights_raw') extend {
  primary_key: id
  join_many: segments is segs on segments.flight_id = id
}

source: default_flights is duckdb.table('flights_raw') extend {
  primary_key: id
  join_many: segments is segs(k is 'p') on segments.flight_id = id
}

source: segq is segs(k is 'q') extend { dimension: one is 1 }
source: segd is segs extend { dimension: one is 1 }

// Hops above the invocation: each reads segq's rows, k = 'q'.
source: segq2 is segq extend { dimension: two is 2 }
source: segq_r is segq
source: segq_inc is segq extend {}
source: segq_base is segs(k is 'q') extend { dimension: base_one is 1 }
source: segq_base_ext is segq_base extend { dimension: two is 2 }

// A parameter is read by its name: these read k = 'q'.
source: segown(k::string is 'q') is segd extend { dimension: own_one is 1 }
source: own_flights is duckdb.table('flights_raw') extend {
  primary_key: id
  join_many: segments is segown on segments.flight_id = id
}
`,
         },
         seedSql: [
            `CREATE TABLE flights_raw AS SELECT * FROM (VALUES
               (1, 'AA'), (2, 'BB')
             ) AS t(id, carrier)`,
            `CREATE TABLE segs_raw AS SELECT * FROM (VALUES
               (10, 1, 'p', 2.0), (11, 1, 'q', 3.0), (12, 2, 'q', 4.0), (13, 2, 'p', 1.5)
             ) AS t(seg_id, flight_id, kind, miles)`,
         ],
         preaggregate: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   it("answers a grand total through the join live (7, the q rows; the rollup at k = 'p' gave 3.5)", async () => {
      const malloy = "run: flights -> { aggregate: segments.seg_miles }";
      const run = await fixture.run({ name: malloy, malloy });
      expectLive(run);
      expect(run.live.map((r) => Number(r.seg_miles))).toEqual([7]);
   });

   it("answers by carrier through the join live (AA 3, BB 4; the rollup gave AA 2, BB 1.5)", async () => {
      const malloy =
         "run: flights -> { group_by: carrier; aggregate: segments.seg_miles; order_by: carrier }";
      const run = await fixture.run({ name: malloy, malloy });
      expectLive(run);
      expect(run.live.map((r) => [r.carrier, Number(r.seg_miles)])).toEqual([
         ["AA", 3],
         ["BB", 4],
      ]);
   });

   it("says why the join answers live: its arguments", async () => {
      const [reason] = await reasonsOf(
         fixture,
         "run: flights -> { aggregate: segments.seg_miles }",
      );
      expect(reason?.reason).toBe("COUNT_SEMANTICS");
      if (reason?.detail !== undefined) {
         expect(reason.detail).toContain(
            "`segments` joins `segs` with arguments (`k`)",
         );
      }
   });

   it("answers an extension of an invocation live (7; the rollup at k = 'p' gave 3.5)", async () => {
      const malloy = "run: segq -> { aggregate: seg_miles }";
      const run = await fixture.run({ name: malloy, malloy });
      expectLive(run);
      expect(run.live.map((r) => Number(r.seg_miles))).toEqual([7]);
      const [reason] = await reasonsOf(fixture, malloy);
      expect(reason?.reason).toBe("GRAIN_TOO_COARSE");
   });

   for (const malloy of [
      "run: segown -> { aggregate: seg_miles }",
      "run: segown extend { dimension: z is 1 } -> { aggregate: seg_miles }",
      "run: own_flights -> { aggregate: seg_miles is segments.seg_miles }",
   ]) {
      it(`answers live, at the default a source above declares: ${malloy}`, async () => {
         const run = await fixture.run({ name: malloy, malloy });
         expectLive(run);
         expect(run.live.map((r) => Number(r.seg_miles))).toEqual([7]);
      });
   }

   // Live, on the base as at head: the query does not compile against the
   // rollup, whose source declares no parameter.
   for (const [args, miles] of [
      ["k is 'q'", 7],
      ["k is 'p'", 3.5],
   ] as const) {
      it(`answers a query on an invocation (${args}) live, MISSING_FIELD`, async () => {
         const malloy = `run: segs(${args}) -> { aggregate: seg_miles }`;
         const run = await fixture.run({ name: malloy, malloy });
         expectLive(run);
         expect(run.live.map((r) => Number(r.seg_miles))).toEqual([miles]);
         const [reason] = await reasonsOf(fixture, malloy);
         expect(reason?.reason).toBe("MISSING_FIELD");
      });
   }

   // A source above the invocation, at any depth: the rollup at k = 'p'
   // served 3.5 for each. Live does not compile them today (Malloy:
   // "Parameter 'k' has no value supplied"), and the served run now
   // answers live too, so it fails the same way rather than read the rollup.
   for (const name of ["segq2", "segq_r", "segq_inc", "segq_base_ext"]) {
      it(`never answers ${name}, above an invocation, from the rollup`, async () => {
         const malloy = `run: ${name} -> { aggregate: seg_miles }`;
         fixture.setBindings([]);
         await expect(fixture.runAsIs(malloy)).rejects.toThrow(
            "has no value supplied",
         );
         fixture.setBindings(fixture.bindings);
         await expect(fixture.runAsIs(malloy)).rejects.toThrow(
            "has no value supplied",
         );
      });
   }

   it("still serves the source as declared", async () => {
      const malloy = "run: segs -> { aggregate: seg_miles }";
      expectServedFromRollup(await fixture.run({ name: malloy, malloy }));
   });

   it("still serves an extension that binds no arguments", async () => {
      const malloy = "run: segd -> { aggregate: seg_miles }";
      expectServedFromRollup(await fixture.run({ name: malloy, malloy }));
   });

   it("still serves a join that passes no arguments", async () => {
      const malloy =
         "run: plain_flights -> { group_by: carrier; aggregate: segments.seg_miles; order_by: carrier }";
      expectServedFromRollup(await fixture.run({ name: malloy, malloy }));
   });

   it("still serves a join that writes the defaults out", async () => {
      const malloy =
         "run: default_flights -> { group_by: carrier; aggregate: segments.seg_miles; order_by: carrier }";
      expectServedFromRollup(await fixture.run({ name: malloy, malloy }));
   });
});

describe("R4: a join to a rollup keyed across types (bigint against double) answers live", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `source: segments is duckdb.table('segs_raw') extend {
  primary_key: seg_id
  #(rollup) grain=["flight_id"]
  measure: seg_miles is miles.sum()
  #(rollup) grain=["flight_id"]
  measure: seg_count is count()
}

source: cast_segments is duckdb.table('segs_raw') extend {
  primary_key: seg_id
  dimension: flight_key is flight_id::"BIGINT"
  #(rollup) grain=["flight_key"]
  measure: seg_miles is miles.sum()
  #(rollup) grain=["flight_key"]
  measure: seg_count is count()
}

source: big_segments is duckdb.table('big_segs_raw') extend {
  primary_key: seg_id
  #(rollup) grain=["flight_id"]
  measure: seg_miles is miles.sum()
  #(rollup) grain=["flight_id"]
  measure: seg_count is count()
}

source: flights is duckdb.table('flights_raw') extend {
  primary_key: id
  join_many: segments on segments.flight_id = id
}

source: cast_flights is duckdb.table('flights_raw') extend {
  primary_key: id
  join_many: cast_segments on cast_segments.flight_key = id
}

source: same_type_flights is duckdb.table('flights_raw') extend {
  primary_key: id
  join_many: big_segments on big_segments.flight_id = id
}
`,
         },
         seedSql: [
            `CREATE TABLE flights_raw AS SELECT * FROM (VALUES
               (9007199254740992::BIGINT, 'AA'), (9007199254740993::BIGINT, 'BB')
             ) AS t(id, carrier)`,
            `CREATE TABLE segs_raw AS SELECT * FROM (VALUES
               (1, 9007199254740992::DOUBLE, 2.0), (2, 9007199254740992::DOUBLE, 3.0)
             ) AS t(seg_id, flight_id, miles)`,
            `CREATE TABLE big_segs_raw AS SELECT * FROM (VALUES
               (1, 9007199254740992::BIGINT, 2.0), (2, 9007199254740992::BIGINT, 3.0),
               (3, 9007199254740993::BIGINT, 4.0)
             ) AS t(seg_id, flight_id, miles)`,
         ],
         preaggregate: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   it("answers a grand total live (10 and 4; the rollup gave 5 and 2)", async () => {
      const malloy =
         "run: flights -> { aggregate: segments.seg_miles, segments.seg_count }";
      const run = await fixture.run({ name: malloy, malloy });
      expectLive(run);
      expect(
         run.live.map((r) => [Number(r.seg_miles), Number(r.seg_count)]),
      ).toEqual([[10, 4]]);
   });

   it("answers by carrier live", async () => {
      const malloy =
         "run: flights -> { group_by: carrier; aggregate: segments.seg_miles, segments.seg_count; order_by: carrier }";
      expectLive(await fixture.run({ name: malloy, malloy }));
   });

   it("says why: the two sides of the key compare in different types", async () => {
      const [reason] = await reasonsOf(
         fixture,
         "run: flights -> { aggregate: segments.seg_miles }",
      );
      expect(reason?.reason).toBe("COUNT_SEMANTICS");
      if (reason?.detail !== undefined) {
         expect(reason.detail).toContain(
            "compares `segments.flight_id` (number, float or decimal) to `id` (number, bigint)",
         );
      }
   });

   it("still serves a key of exactly one type", async () => {
      const malloy =
         "run: same_type_flights -> { group_by: carrier; aggregate: big_segments.seg_miles, big_segments.seg_count; order_by: carrier }";
      expectServedFromRollup(await fixture.run({ name: malloy, malloy }));
   });

   it("serves the remedy: a dimension that casts the joined side to the key's type", async () => {
      const malloy =
         "run: cast_flights -> { group_by: carrier; aggregate: cast_segments.seg_miles, cast_segments.seg_count; order_by: carrier }";
      expectServedFromRollup(await fixture.run({ name: malloy, malloy }));
   });
});

describe("R4: a rollup whose grain reads a join_one with arguments, or keyed across types, answers live", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `##! experimental.parameters
source: cust(p::number is 5) is duckdb.table('cust_raw') extend {
  where: cost = p
}
source: big_cust is duckdb.table('big_cust_raw')

source: orders is duckdb.table('orders_raw') extend {
  primary_key: id
  join_one: c is cust(p is 6) on c.id = cust_id
  dimension: region is c.region
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}

source: plain_orders is duckdb.table('orders_raw') extend {
  primary_key: id
  join_one: c is cust on c.id = cust_id
  dimension: region is c.region
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}

source: typed_orders is duckdb.table('orders_raw') extend {
  primary_key: id
  join_one: c is big_cust on c.id = cust_key
  dimension: region is c.region
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`,
         },
         seedSql: [
            // At p = 5, one row per id; at p = 6, id 1 twice.
            `CREATE TABLE cust_raw AS SELECT * FROM (VALUES
               (1, 'east', 5), (2, 'west', 5), (1, 'east', 6), (1, 'west', 6)
             ) AS t(id, region, cost)`,
            // Unique as bigints; both equal 9007199254740992 as doubles.
            `CREATE TABLE big_cust_raw AS SELECT * FROM (VALUES
               (9007199254740992::BIGINT, 'east'), (9007199254740993::BIGINT, 'west')
             ) AS t(id, region)`,
            `CREATE TABLE orders_raw AS SELECT * FROM (VALUES
               (1, 1, 9007199254740992::DOUBLE, 10.0), (2, 2, 7::DOUBLE, 5.0)
             ) AS t(id, cust_id, cust_key, amount)`,
         ],
         preaggregate: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   it("answers a total over a grain join_one invoked with arguments live", async () => {
      const malloy = "run: orders -> { aggregate: total }";
      const run = await fixture.run({ name: malloy, malloy });
      expectLive(run);
      expect(run.live.map((r) => Number(r.total))).toEqual([15]);
   });

   it("answers a total over a grain join_one keyed across types live", async () => {
      const malloy = "run: typed_orders -> { aggregate: total }";
      const run = await fixture.run({ name: malloy, malloy });
      expectLive(run);
      expect(run.live.map((r) => Number(r.total))).toEqual([15]);
   });

   it("still serves a grain join_one with no arguments and one key type", async () => {
      const malloy = "run: plain_orders -> { aggregate: total }";
      expectServedFromRollup(await fixture.run({ name: malloy, malloy }));
   });
});
