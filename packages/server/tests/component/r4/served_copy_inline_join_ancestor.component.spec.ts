// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for an inlined join_one declared in a kept ancestor's block: an
 * extension table (P10) whose `inline=` names a join its parent declares. The
 * extension's re-root keeps its ancestors' blocks, so the join's definition is
 * in the kept text, not the extension's own: the served copy takes it out of
 * the kept blocks and puts the record of stored columns in its place, as it
 * does for a join in the source's own text. Every answer equals live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const seedSql = [
   `CREATE TABLE carriers AS SELECT * FROM (VALUES
      ('AA', 'American', 'east', 10.0),
      ('UA', 'United', 'west', 20.0),
      ('DL', 'Delta', 'east', 30.0)
    ) AS t(code, nickname, region, fee)`,
   `CREATE TABLE flights AS SELECT * FROM (VALUES
      (1, 'AA', 100.0), (2, 'AA', 250.0), (3, 'UA', 300.0),
      (4, 'DL', 50.0), (5, 'XX', 75.0), (6, 'UA', 120.0), (7, NULL, 10.0)
    ) AS t(id, carrier, distance)`,
];

/**
 * `parentInline`: the `inline=` on the parent's own `#(materialize)`.
 * `joinAccess`: the access label on the parent's join (row 24 with #1661's
 * follow-up), `""` for a public one.
 */
function model(parentInline: string, joinAccess = ""): string {
   const flag = joinAccess ? "##! experimental { access_modifiers }\n" : "";
   return `${flag}source: carriers is duckdb.table('carriers') extend {
  primary_key: code
  dimension: loud_name is upper(nickname)
  measure: carrier_count is count()
}

#(materialize) ${parentInline}name="flights_t"
source: flights is duckdb.table('flights') extend {
  primary_key: id
  ${joinAccess}join_one: carriers with carrier
  dimension: carrier_region is carriers.region
  measure:
    flight_count is count()
    total_distance is distance.sum()
    fee_per_flight is sum(carriers.fee)
  view: by_carrier is {
    group_by: carriers.nickname
    aggregate: flight_count, total_distance
  }
}

#(materialize) inline=["carriers"] name="long_t"
source: long_flights is flights extend {
  where: distance > 60
  dimension: shout is upper(carriers.nickname)
}
`;
}

const QUERIES = [
   [
      "a joined dimension",
      "run: long_flights -> { group_by: carriers.nickname; aggregate: flight_count, total_distance }",
   ],
   [
      "the extension's own dimension over the join",
      "run: long_flights -> { group_by: shout; aggregate: flight_count }",
   ],
   [
      "the ancestor's dimension over the join",
      "run: long_flights -> { group_by: carrier_region; aggregate: fee_per_flight }",
   ],
   [
      "a joined source's computed dimension",
      "run: long_flights -> { group_by: carriers.loud_name; aggregate: total_distance }",
   ],
   ["the ancestor's view through the join", "run: long_flights -> by_carrier"],
] as const;

// The tables sit in the source's own warehouse, so the parent's join kept as
// written stays on one connection and nothing is left out, whether or not
// the parent inlines it too.
for (const [label, parentInline] of [
   ["the parent inlining it too", 'inline=["carriers"] '],
   ["the parent not inlining it", ""],
] as const) {
   describe(`R4: an inlined join declared in a kept ancestor's block (${label})`, () => {
      let fixture: R4Fixture;
      beforeAll(async () => {
         fixture = await buildScenario({
            files: { "m.malloy": model(parentInline) },
            seedSql,
            materialize: true,
         });
      });
      afterAll(async () => {
         await disposeScenarios();
      });

      it("replaces the ancestor's join with the record: nothing kept as written", async () => {
         expect(await fixture.servedCopyProblems()).toEqual([]);
      });

      it("builds the extension's stored rows exactly as the raw chain would", async () => {
         const stored = await fixture.storedSQL(
            (t) =>
               `SELECT id, shout, carriers__nickname FROM ${t("long_flights")} ORDER BY id`,
         );
         const raw = await fixture.storedSQL(
            () =>
               "SELECT f.id, upper(c.nickname) AS shout, c.nickname AS carriers__nickname " +
               "FROM flights f LEFT JOIN carriers c ON f.carrier = c.code " +
               "WHERE f.distance > 60 ORDER BY f.id",
         );
         expect(rowDifference(raw, stored)).toBeUndefined();
         expect(stored.length).toBe(5);
      });

      for (const [name, malloy] of QUERIES) {
         it(`serves ${name} from the extension's table`, async () => {
            const run = await fixture.run({ name, malloy });
            expect(rowDifference(run.live, run.served)).toBeUndefined();
            expect(run.servedVia).toBe("served_copy");
            fixture.setBindings(fixture.bindings);
            const { path } = await fixture.runAsIs(malloy);
            expect(path?.servedBy).toMatchObject({
               kind: "materialized",
               tableId: fixture.tableIds.long_flights,
               via: "served_copy",
            });
         });
      }
   });
}

/**
 * The same chain with the parent's join `internal` (row 24 with #1661's
 * follow-up): the served record keeps the join `internal`, so a caller
 * reads `carriers.<field>` exactly where live lets it (through its own
 * `extend`, never a plain `group_by:`), while the author's fields and view
 * over the join answer from the extension's table.
 */
describe("R4: an internal inlined join declared in a kept ancestor's block", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": model('inline=["carriers"] ', "internal "),
         },
         seedSql,
         materialize: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   it("re-roots both sources with no problem", async () => {
      expect(await fixture.servedCopyProblems()).toEqual([]);
   });

   for (const [name, malloy] of [
      [
         "the extension's own dimension over the join",
         "run: long_flights -> { group_by: shout; aggregate: flight_count }",
      ],
      [
         "the ancestor's dimension over the join",
         "run: long_flights -> { group_by: carrier_region; aggregate: total_distance }",
      ],
      [
         "the ancestor's view through the join",
         "run: long_flights -> by_carrier",
      ],
      [
         "a caller's own extend reading the internal join",
         "run: long_flights extend { dimension: nick is carriers.nickname } -> { group_by: nick; aggregate: flight_count }",
      ],
   ] as const) {
      it(`serves ${name} from its table with live's rows`, async () => {
         const run = await fixture.run({ name, malloy });
         expect(run.live.length).toBeGreaterThan(0);
         expect(rowDifference(run.live, run.served)).toBeUndefined();
         expect(run.servedVia).toBe("served_copy");
      });
   }

   for (const malloy of [
      "run: long_flights -> { group_by: carriers.nickname }",
      "run: flights -> { group_by: carriers.nickname }",
      "run: long_flights -> { select: carriers }",
      "run: long_flights -> { group_by: carriers__nickname__stored }",
      "run: long_flights extend { dimension: x is carriers__nickname__stored } -> { group_by: x }",
   ]) {
      it(`refuses ${malloy}, as live does`, async () => {
         fixture.setBindings([]);
         let live: unknown;
         try {
            await fixture.runAsIs(malloy);
         } catch (e) {
            live = e;
         }
         fixture.setBindings(fixture.bindings);
         let served: unknown;
         try {
            await fixture.runAsIs(malloy);
         } catch (e) {
            served = e;
         }
         expect(live).toBeDefined();
         expect(served).toBeDefined();
         expect(String(served)).not.toMatch(/American|United|Delta/);
      });
   }
});
