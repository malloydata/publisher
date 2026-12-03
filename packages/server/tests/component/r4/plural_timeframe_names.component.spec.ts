// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4: a column named by a plural timeframe word (`minutes`, `hours`, `days`,
 * …), which Malloy reads as a keyword bare, so the author writes it quoted.
 * Every Malloy text Publisher generates over it quotes it too: the stored
 * source and the rollup are built and answer equal to live, on either tier.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   DESTINATION,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const SEED = [
   `CREATE TABLE rides AS SELECT * FROM (VALUES
      ('member', 10, 1), ('member', 20, 2), ('casual', 5, 3)
    ) AS t(rider_type, minutes, hours)`,
];

function model(storage: string): string {
   return `#(materialize)${storage}
source: rides_stored is duckdb.table('rides') extend {
  measure: total_minutes is \`minutes\`.sum()
}

source: rides is duckdb.table('rides') extend {
  #(rollup) grain=["rider_type"]${storage}
  measure: total_minutes is \`minutes\`.sum()
  #(rollup) grain=["rider_type"]${storage}
  measure: total_hours is \`hours\`.sum()
}
`;
}

for (const [label, storage] of [
   ["database", ""],
   ["storage=", ` storage="${DESTINATION}"`],
] as const) {
   describe(`R4: a plural timeframe word as a column name, ${label}`, () => {
      let fixture: R4Fixture;
      beforeAll(async () => {
         fixture = await buildScenario({
            files: { "m.malloy": model(storage) },
            seedSql: SEED,
            materialize: true,
            preaggregate: true,
         });
      });
      afterAll(async () => {
         await disposeScenarios();
      });

      it("serves the stored source from its table, equal to live", async () => {
         const run = await fixture.run({
            name: "stored",
            malloy:
               "run: rides_stored -> { group_by: rider_type; aggregate: total_minutes; order_by: rider_type }",
         });
         expect(run.live.length).toBe(2);
         expect(rowDifference(run.live, run.served)).toBeUndefined();
         expect(run.servedBy?.kind).toBe("materialized");
      });

      it("serves the rollup, equal to live", async () => {
         const run = await fixture.run({
            name: "rollup",
            malloy:
               "run: rides -> { group_by: rider_type; aggregate: total_minutes, total_hours; order_by: rider_type }",
         });
         expect(rowDifference(run.live, run.served)).toBeUndefined();
         expect(run.servedBy?.kind).toBe("rollup");
      });
   });
}
