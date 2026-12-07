// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for a v1 `#@ preaggregate` over a `#@ persist` base, with
 * PUBLISHER_MATERIALIZE at its default (off), where `#@ preaggregate` is the
 * spelling that builds. The line is read as a `#(rollup)` declaration
 * and built over the author's rows by the rollup leg, so it builds and serves
 * as that declaration would: a covered query is answered from the rollup,
 * equal to live, and an uncovered one as it was before, equal to live.
 *
 * Both base shapes. A query-shaped base builds its own stored table, which
 * still answers what no rollup covers. A table extended with measures is not
 * a build root, so its `#@ persist` plans nothing (`persist-not-materializable`)
 * and what no rollup covers is answered live; its rollups build and serve
 * all the same, in the base's warehouse beside it.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
   type R4Run,
} from "./harness";

const seedSql = [
   `CREATE TABLE orders_raw AS SELECT * FROM (VALUES
      (1, 10.0, 'A', 'east', TIMESTAMP '2026-01-01 08:00:00'),
      (2, 20.0, 'A', 'west', TIMESTAMP '2026-01-02 09:00:00'),
      (3, 30.0, 'B', 'east', TIMESTAMP '2026-02-01 10:00:00'),
      (4,  5.0, 'B', 'east', TIMESTAMP '2026-02-03 11:00:00'),
      (5, 12.5, 'C', 'west', TIMESTAMP '2026-03-04 23:30:00')
    ) AS t(id, amount, category, region, order_time)`,
];

function expectServedFromRollup(run: R4Run): void {
   expect(run.servedBy?.kind).toBe("rollup");
   expect(rowDifference(run.live, run.served)).toBeUndefined();
}

/** Not a rollup: answered as before, equal to live. */
function expectNotFromRollup(run: R4Run): void {
   expect(run.servedBy?.kind).not.toBe("rollup");
   expect(rowDifference(run.live, run.served)).toBeUndefined();
}

const ROLLUP_BY_CATEGORY = /^daily__rollup__category__[0-9a-f]{8}$/;
const ROLLUP_BY_REGION = /^daily__rollup__region__[0-9a-f]{8}$/;

const SHAPES: Record<string, { text: string; baseStored: boolean }> = {
   "a query-shaped base": {
      baseStored: true,
      text: `##! experimental.persistence
#@ persist
source: daily is duckdb.table('orders_raw') -> {
  group_by: category, region, d is order_time.day
  aggregate: amount_sum is amount.sum(), n is count()
} extend {
  #@ preaggregate grain="category"
  #@ preaggregate grain="region"
  measure: total is amount_sum.sum()
  #@ preaggregate grain="category"
  measure: order_count is n.sum()
}
`,
   },
   "a table extended with measures": {
      baseStored: false,
      text: `##! experimental.persistence
#@ persist
source: daily is duckdb.table('orders_raw') extend {
  dimension: d is order_time.day
  #@ preaggregate grain="category"
  #@ preaggregate grain="region"
  measure: total is amount.sum()
  #@ preaggregate grain="category"
  measure: order_count is count()
}
`,
   },
};

for (const [shape, { text, baseStored }] of Object.entries(SHAPES)) {
   describe(`R4: a v1 #@ preaggregate over a persisted base, on ${shape}`, () => {
      let restore: () => void;
      let fixture: R4Fixture;
      beforeAll(async () => {
         restore = installSettings({
            env: {},
         }).restore;
         fixture = await buildScenario({
            files: { "m.malloy": text },
            seedSql,
            preaggregate: true,
         });
      });
      afterAll(async () => {
         restore();
         await disposeScenarios();
      });

      it("builds both grains, each apart from the base's table", () => {
         const rollups = Object.keys(fixture.rollupTables);
         expect(rollups.sort()).toEqual([
            expect.stringMatching(ROLLUP_BY_CATEGORY),
            expect.stringMatching(ROLLUP_BY_REGION),
         ]);
         expect(Object.keys(fixture.physicalTables).sort()).toEqual(
            (baseStored ? ["daily", ...rollups] : rollups).sort(),
         );
         if (baseStored) {
            for (const r of rollups) {
               expect(fixture.physicalTables.daily).not.toBe(
                  fixture.physicalTables[r],
               );
            }
         }
      });

      it("serves a query the category grain covers from it, equal to live", async () => {
         expectServedFromRollup(
            await fixture.run({
               name: "category rollup",
               malloy:
                  "run: daily -> { group_by: category; aggregate: total, order_count }",
            }),
         );
      });

      it("serves a query the region grain covers from it, equal to live", async () => {
         expectServedFromRollup(
            await fixture.run({
               name: "region rollup",
               malloy: "run: daily -> { group_by: region; aggregate: total }",
            }),
         );
      });

      it(
         baseStored
            ? "answers a query no rollup covers from the base's stored table"
            : "answers a query no rollup covers live, as the base has no table",
         async () => {
            const run = await fixture.run({
               name: "uncovered",
               malloy: "run: daily -> { group_by: d; aggregate: total }",
            });
            expectNotFromRollup(run);
            expect(run.servedFrom).toBe(baseStored ? "database" : null);
         },
      );

      if (baseStored) {
         it("still serves the base's own measures from its stored table", async () => {
            const run = await fixture.run({
               name: "the base",
               malloy:
                  "run: daily -> { group_by: region, category; aggregate: s is amount_sum.sum() }",
            });
            expectNotFromRollup(run);
            expect(run.servedFrom).toBe("database");
         });
      }
   });
}
