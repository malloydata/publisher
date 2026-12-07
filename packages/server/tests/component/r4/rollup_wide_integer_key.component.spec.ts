// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(rollup)` keyed through a join on DuckDB's `HUGEINT` against
 * `UHUGEINT`, end to end. Malloy records both as a `bigint` number, so the
 * key type rule passed them, and DuckDB's `=` compares the pair as DOUBLE:
 * keys 9007199254740992 and 9007199254740993 both equal the other side's
 * 9007199254740992. Two wrong answers followed:
 *
 *  - a join to a rolled-up source: the rollup's one row per key met source
 *    rows the join does not (a grand total of 9 miles and 3 segments served,
 *    18 and 6 live);
 *  - a rollup whose grain reads through a join_one: its grain join key check
 *    grouped the joined key in its own type and passed, so a query that reads
 *    nothing through the join summed partials the join had repeated (3 orders
 *    and 21 served, 2 and 11 live).
 *
 * Now the join to a rollup whose key column its build stored as a 128-bit
 * integer answers live unless the build's key type probe of the join found
 * the query source's key the same 128-bit type (a mixed pair, or a probe it
 * could not read, answers live), and a grain join key check whose two sides
 * are that pair records the key repeated. Keys of one type are served from
 * the rollup as before.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
   type R4Run,
} from "./harness";

/** Live answered, equal to live. */
function expectLive(run: R4Run): void {
   expect(rowDifference(run.live, run.served)).toBeUndefined();
   expect(run.servedBy?.kind).not.toBe("rollup");
}

/** A served run read a rollup and answered as live did. */
function expectServedFromRollup(run: R4Run): void {
   expect(rowDifference(run.live, run.served)).toBeUndefined();
   expect(run.servedBy?.kind).toBe("rollup");
}

/** A scenario of `m.malloy` over `seedSql`, its rollups built and checked. */
function scenario(
   model: string,
   seedSql: string[],
   options: {
      joinKeyTypeProbes?: "unread";
      probesBuiltFrom?: Record<string, string>;
   } = {},
) {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: { "m.malloy": model },
         seedSql,
         preaggregate: true,
         ...options,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });
   return () => fixture;
}

const SEGMENTS = `source: segments is duckdb.table('segs_raw') extend {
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
`;

const TOTAL =
   "run: flights -> { aggregate: segments.seg_miles, segments.seg_count }";
const BY_CARRIER =
   "run: flights -> { group_by: carrier; aggregate: segments.seg_miles, segments.seg_count; order_by: carrier }";

describe("R4: a join to a rollup keyed UHUGEINT against HUGEINT answers live", () => {
   const fixture = scenario(SEGMENTS, [
      `CREATE TABLE flights_raw AS SELECT * FROM (VALUES
         (9007199254740992::UHUGEINT, 'AA'), (9007199254740993::UHUGEINT, 'BB')
       ) AS t(id, carrier)`,
      `CREATE TABLE segs_raw AS SELECT * FROM (VALUES
         (1, 9007199254740992::HUGEINT, 2.0), (2, 9007199254740992::HUGEINT, 3.0),
         (3, 9007199254740993::HUGEINT, 4.0)
       ) AS t(seg_id, flight_id, miles)`,
   ]);

   it("answers a grand total live (18 and 6; the rollup gave 9 and 3)", async () => {
      const run = await fixture().run({ name: TOTAL, malloy: TOTAL });
      expectLive(run);
      expect(
         run.live.map((r) => [Number(r.seg_miles), Number(r.seg_count)]),
      ).toEqual([[18, 6]]);
   });

   it("answers by carrier live", async () => {
      expectLive(await fixture().run({ name: BY_CARRIER, malloy: BY_CARRIER }));
   });

   it("says why: the rollup's key is HUGEINT and the query's UHUGEINT", async () => {
      expect(await rollupDetails(fixture(), TOTAL)).toContain(
         "the rollup's key `segments.flight_id` is a 128-bit integer (HUGEINT) and the query's key is UHUGEINT, which DuckDB compares as DOUBLE",
      );
   });
});

/** What the path report says of each rollup it considered for `malloy`. */
async function rollupDetails(f: R4Fixture, malloy: string): Promise<string> {
   f.setBindings(f.bindings);
   const { path } = await f.runAsIs(malloy);
   return (path?.considered ?? [])
      .filter((c) => c.kind === "rollup")
      .map((c) => (c as { detail?: string }).detail ?? "")
      .join("\n");
}

/** Flights keyed `type` and segments keyed `type`, with keys one apart past 2^53. */
function sameTypeSeed(type: string): string[] {
   return [
      `CREATE TABLE flights_raw AS SELECT * FROM (VALUES
         (9007199254740992::${type}, 'AA'), (9007199254740993::${type}, 'BB')
       ) AS t(id, carrier)`,
      `CREATE TABLE segs_raw AS SELECT * FROM (VALUES
         (1, 9007199254740992::${type}, 2.0), (2, 9007199254740992::${type}, 3.0),
         (3, 9007199254740993::${type}, 4.0)
       ) AS t(seg_id, flight_id, miles)`,
   ];
}

for (const type of ["HUGEINT", "UHUGEINT"]) {
   describe(`R4: a join to a rollup keyed ${type} against ${type} past 2^53 is served from the rollup`, () => {
      const fixture = scenario(SEGMENTS, sameTypeSeed(type));

      it("serves a grand total and by carrier from the rollup, equal to live", async () => {
         const total = await fixture().run({ name: TOTAL, malloy: TOTAL });
         expectServedFromRollup(total);
         expect(
            total.live.map((r) => [Number(r.seg_miles), Number(r.seg_count)]),
         ).toEqual([[9, 3]]);
         expectServedFromRollup(
            await fixture().run({ name: BY_CARRIER, malloy: BY_CARRIER }),
         );
      });
   });
}

describe("R4: a join to a rollup keyed HUGEINT against HUGEINT whose key type probe could not be read answers live", () => {
   const fixture = scenario(SEGMENTS, sameTypeSeed("HUGEINT"), {
      joinKeyTypeProbes: "unread",
   });

   it("answers a grand total and by carrier live", async () => {
      expectLive(await fixture().run({ name: TOTAL, malloy: TOTAL }));
      expectLive(await fixture().run({ name: BY_CARRIER, malloy: BY_CARRIER }));
   });

   it("says why: the query's key type was not recorded", async () => {
      expect(await rollupDetails(fixture(), TOTAL)).toContain(
         "the rollup's key `segments.flight_id` is a 128-bit integer (HUGEINT), and the query's key type was not recorded by its build",
      );
   });
});

describe("R4: a join to a rollup keyed BIGINT against BIGINT past 2^53 is served from the rollup", () => {
   const fixture = scenario(SEGMENTS, [
      `CREATE TABLE flights_raw AS SELECT * FROM (VALUES
         (9007199254740992::BIGINT, 'AA'), (9007199254740993::BIGINT, 'BB')
       ) AS t(id, carrier)`,
      `CREATE TABLE segs_raw AS SELECT * FROM (VALUES
         (1, 9007199254740992::BIGINT, 2.0), (2, 9007199254740992::BIGINT, 3.0),
         (3, 9007199254740993::BIGINT, 4.0)
       ) AS t(seg_id, flight_id, miles)`,
   ]);

   it("serves a grand total and by carrier from the rollup, equal to live", async () => {
      expectServedFromRollup(
         await fixture().run({ name: TOTAL, malloy: TOTAL }),
      );
      expectServedFromRollup(
         await fixture().run({ name: BY_CARRIER, malloy: BY_CARRIER }),
      );
   });
});

const ORDERS = `source: carriers is duckdb.table('carriers_raw') extend { primary_key: code }
source: orders is duckdb.table('orders_raw') extend {
  primary_key: id
  join_one: carriers on carriers.code = ck
  #(rollup) grain=["carriers.name"]
  measure: n is count()
  #(rollup) grain=["carriers.name"]
  measure: amt is amount.sum()
}
`;

const ORDERS_TOTAL = "run: orders -> { aggregate: n, amt }";
const BY_NAME =
   "run: orders -> { group_by: carriers.name; aggregate: n, amt; order_by: name }";

describe("R4: a rollup grouped through a join_one keyed UHUGEINT against HUGEINT answers a query that reads nothing through the join live", () => {
   const fixture = scenario(ORDERS, [
      `CREATE TABLE carriers_raw AS SELECT * FROM (VALUES
         (9007199254740992::HUGEINT, 'x'), (9007199254740993::HUGEINT, 'y')
       ) AS t(code, name)`,
      `CREATE TABLE orders_raw AS SELECT * FROM (VALUES
         (1, 9007199254740992::UHUGEINT, 10.0), (2, 5::UHUGEINT, 1.0)
       ) AS t(id, ck, amount)`,
   ]);

   it("answers the total live (2 and 11; the rollup gave 3 and 21)", async () => {
      const run = await fixture().run({
         name: ORDERS_TOTAL,
         malloy: ORDERS_TOTAL,
      });
      expectLive(run);
      expect(run.live.map((r) => [Number(r.n), Number(r.amt)])).toEqual([
         [2, 11],
      ]);
   });

   it("still serves a query that reads through the join, equal to live", async () => {
      expectServedFromRollup(
         await fixture().run({ name: BY_NAME, malloy: BY_NAME }),
      );
   });
});

describe("R4: a rollup grouped through a join_one keyed HUGEINT against HUGEINT serves the total from the rollup", () => {
   const fixture = scenario(ORDERS, [
      `CREATE TABLE carriers_raw AS SELECT * FROM (VALUES
         (9007199254740992::HUGEINT, 'x'), (9007199254740993::HUGEINT, 'y')
       ) AS t(code, name)`,
      `CREATE TABLE orders_raw AS SELECT * FROM (VALUES
         (1, 9007199254740992::HUGEINT, 10.0), (2, 5::HUGEINT, 1.0)
       ) AS t(id, ck, amount)`,
   ]);

   it("serves the total from the rollup, equal to live", async () => {
      const run = await fixture().run({
         name: ORDERS_TOTAL,
         malloy: ORDERS_TOTAL,
      });
      expectServedFromRollup(run);
      expect(run.live.map((r) => [Number(r.n), Number(r.amt)])).toEqual([
         [2, 11],
      ]);
   });
});

describe("R4: a join repointed to another key field since its rollup was built answers live", () => {
   // Built while `flights` joined `segments` on `id` (HUGEINT, the
   // rollup's own type); served after the join moved to `alt_id`
   // (UHUGEINT), with the rollup not rebuilt.
   const repointed = SEGMENTS.replace(
      "segments.flight_id = id",
      "segments.flight_id = alt_id",
   ).replace("primary_key: id", "primary_key: alt_id");
   const fixture = scenario(
      repointed,
      [
         `CREATE TABLE flights_raw AS SELECT * FROM (VALUES
            (9007199254740992::HUGEINT, 9007199254740992::UHUGEINT, 'AA'),
            (9007199254740993::HUGEINT, 9007199254740993::UHUGEINT, 'BB')
          ) AS t(id, alt_id, carrier)`,
         sameTypeSeed("HUGEINT")[1],
      ],
      { probesBuiltFrom: { "m.malloy": SEGMENTS } },
   );

   it("answers a grand total and by carrier live, equal to live", async () => {
      expectLive(await fixture().run({ name: TOTAL, malloy: TOTAL }));
      expectLive(await fixture().run({ name: BY_CARRIER, malloy: BY_CARRIER }));
   });

   it("says why: the query's key type was not recorded for the field it reads now", async () => {
      expect(await rollupDetails(fixture(), TOTAL)).toContain(
         "the rollup's key `segments.flight_id` is a 128-bit integer (HUGEINT), and the query's key type was not recorded by its build",
      );
   });
});

/** Flights with a HUGEINT `h_id` and a UHUGEINT `u_id`, keys one apart past 2^53. */
const TWO_KEY_FLIGHTS = `CREATE TABLE flights_raw AS SELECT * FROM (VALUES
   (9007199254740992::HUGEINT, 9007199254740992::UHUGEINT, 'AA'),
   (9007199254740993::HUGEINT, 9007199254740993::UHUGEINT, 'BB')
 ) AS t(h_id, u_id, carrier)`;

/** SEGMENTS with `flights` keyed on a dimension `id` computed by `expression`. */
const keyedOn = (expression: string) =>
   SEGMENTS.replace(
      "  primary_key: id\n",
      `  dimension: id is ${expression}\n  primary_key: id\n`,
   );

for (const [label, before, after] of [
   ["a dimension pointed at another column", "h_id", "u_id"],
   ["a computed dimension whose expression changed", "h_id + 0", "u_id + 0"],
]) {
   describe(`R4: a join keyed on ${label} since its rollup was built answers live`, () => {
      // Built while `id` computed a HUGEINT, the rollup's own type; served
      // after the same name computes a UHUGEINT, the rollup not rebuilt.
      const fixture = scenario(
         keyedOn(after),
         [TWO_KEY_FLIGHTS, sameTypeSeed("HUGEINT")[1]],
         { probesBuiltFrom: { "m.malloy": keyedOn(before) } },
      );

      it("answers a grand total and by carrier live (18 and 6)", async () => {
         const total = await fixture().run({ name: TOTAL, malloy: TOTAL });
         expectLive(total);
         expect(
            total.live.map((r) => [Number(r.seg_miles), Number(r.seg_count)]),
         ).toEqual([[18, 6]]);
         expectLive(
            await fixture().run({ name: BY_CARRIER, malloy: BY_CARRIER }),
         );
      });
   });
}

describe("R4: a join keyed on a dimension the build probed unchanged is served from the rollup", () => {
   const fixture = scenario(keyedOn("h_id"), [
      TWO_KEY_FLIGHTS,
      sameTypeSeed("HUGEINT")[1],
   ]);

   it("serves a grand total from the rollup, equal to live", async () => {
      expectServedFromRollup(
         await fixture().run({ name: TOTAL, malloy: TOTAL }),
      );
   });
});

/** Flights in two tables, `flights_h` keyed HUGEINT and `flights_u` keyed UHUGEINT. */
const FLIGHTS_H_AND_U = [
   `CREATE TABLE flights_h AS SELECT * FROM (VALUES
      (9007199254740992::HUGEINT, 'AA'), (9007199254740993::HUGEINT, 'BB')
    ) AS t(id, carrier)`,
   `CREATE TABLE flights_u AS SELECT * FROM (VALUES
      (9007199254740992::UHUGEINT, 'AA'), (9007199254740993::UHUGEINT, 'BB')
    ) AS t(id, carrier)`,
];

for (const [label, read] of [
   ["table", (t: string) => `duckdb.table('${t}')`],
   ["SQL", (t: string) => `duckdb.sql("SELECT * FROM ${t}")`],
] as const) {
   describe(`R4: a joining source read from another ${label} since its rollup was built answers live`, () => {
      // Built while `flights` read HUGEINT keys, the rollup's own type;
      // served after it reads UHUGEINT ones, the field text unchanged and
      // the rollup not rebuilt.
      const reading = (t: string) =>
         SEGMENTS.replace("duckdb.table('flights_raw')", read(t));
      const fixture = scenario(
         reading("flights_u"),
         [...FLIGHTS_H_AND_U, sameTypeSeed("HUGEINT")[1]],
         { probesBuiltFrom: { "m.malloy": reading("flights_h") } },
      );

      it("answers a grand total and by carrier live (18 and 6)", async () => {
         const total = await fixture().run({ name: TOTAL, malloy: TOTAL });
         expectLive(total);
         expect(
            total.live.map((r) => [Number(r.seg_miles), Number(r.seg_count)]),
         ).toEqual([[18, 6]]);
         expectLive(
            await fixture().run({ name: BY_CARRIER, malloy: BY_CARRIER }),
         );
      });
   });
}

describe("R4: a joining source read from SQL the build probed unchanged is served from the rollup", () => {
   const fixture = scenario(
      SEGMENTS.replace(
         "duckdb.table('flights_raw')",
         `duckdb.sql("SELECT * FROM flights_h")`,
      ),
      [...FLIGHTS_H_AND_U, sameTypeSeed("HUGEINT")[1]],
   );

   it("serves a grand total from the rollup, equal to live", async () => {
      expectServedFromRollup(
         await fixture().run({ name: TOTAL, malloy: TOTAL }),
      );
   });
});
