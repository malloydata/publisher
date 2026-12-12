// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for one base whose rollups share a build copy (coverage row
 * `b-hidden`): the copy is made once per base, so it lifts every ancestor
 * statement any of the base's rollups needs, not only those of the first.
 *
 * The coarser rollup (`[region]`, sorted first) reads a private field of the
 * base's own statement and needs no ancestor lifted; the finer one
 * (`[hidden_cat, region]`) groups by a private dimension a source the base
 * extends declares. Lifting only the first plan's ancestors left that
 * dimension private in the copy, the companion failed to compile, and every
 * rollup of the model answered live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const seedSql = [
   `CREATE TABLE orders_raw AS SELECT * FROM (VALUES
      (1, 10.0, 'A', 'east'), (2, 20.0, 'A', 'west'), (3, 30.0, 'B', 'east'),
      (4, 5.0, 'B', 'west'), (5, 12.5, 'C', 'west'), (6, 7.5, 'C', 'east')
    ) AS t(id, amount, category, region)`,
];

const files = {
   "m.malloy": `##! experimental { access_modifiers }
source: orders_base is duckdb.table('orders_raw') extend {
  private dimension: hidden_cat is category
}
source: two_grains is orders_base extend {
  private dimension: secret_amount is amount
  #(rollup) grain=["region"]
  measure: secret_total is secret_amount.sum()
  #(rollup) grain=["hidden_cat", "region"]
  measure: row_count is count()
}
`,
};

describe("R4: rollups sharing one base's build copy lift every ancestor any needs", () => {
   let restore: () => void;
   let fixture: R4Fixture;
   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      // Throws when the rollup companion does not compile.
      fixture = await buildScenario({
         files,
         seedSql,
         preaggregate: true,
      });
   });
   afterAll(async () => {
      restore();
      await disposeScenarios();
   });

   it("refuses neither rollup", () => {
      expect(
         fixture.rollupRefusals.filter((r) => r.sourceName === "two_grains"),
      ).toEqual([]);
   });

   for (const [measure, truthSql] of [
      [
         "secret_total",
         "SELECT region, CAST(SUM(amount) AS DOUBLE) AS secret_total FROM orders_raw GROUP BY 1",
      ],
      [
         "row_count",
         "SELECT region, COUNT(*) AS row_count FROM orders_raw GROUP BY 1",
      ],
   ] as const) {
      it(`answers ${measure} from its rollup, equal to live`, async () => {
         const run = await fixture.run({
            name: measure,
            malloy: `run: two_grains -> { group_by: region; aggregate: ${measure} }`,
            truthSql,
         });
         expect(run.servedBy?.kind).toBe("rollup");
         expect(rowDifference(run.live, run.served)).toBeUndefined();
         expect(rowDifference(run.truth ?? [], run.served)).toBeUndefined();
      });
   }
});
