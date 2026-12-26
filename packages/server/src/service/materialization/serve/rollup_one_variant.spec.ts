// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A rollup is read through one variant, whichever view or measure a query
 * reads: it holds every view that compiles over the rollup, and every measure
 * computed from stored ones. What it cannot hold costs no other query its rollup.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import {
   persistedResultFixture,
   type PersistedResultFixture,
   pinnedOf,
} from "../../../test_helpers/persisted_result_fixture";
import { LegDecline } from "../domain/leg_decline";
import { observeCompiles } from "./compile_timing";

const MODEL = `##! experimental { persistence access_modifiers }
source: orders is duckdb.sql("""
  SELECT * FROM (VALUES (10, 'A', 'east', 'x'), (20, 'B', 'west', 'y')) AS t(amount, category, region, buyer)
""") extend {
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
  #(rollup) grain=["category", "region"]
  measure: n is count()
  measure: aov is total / n
  measure: aov_twice is aov * 2
  measure: biggest is amount.max()
  view: by_category is { group_by: category; aggregate: total }
  view: top is by_category + { limit: 1 }
  view: by_buyer is { group_by: buyer; aggregate: total }
  view: top_buyer is by_buyer + { limit: 1 }
  view: nests_buyers is { group_by: region; nest: by_buyer }
  view: top_buyer_east is top_buyer + { where: region = 'east' }
  view: average is { group_by: region; aggregate: aov_twice }
  view: largest is { group_by: region; aggregate: biggest }
  internal view: hidden is { group_by: region; aggregate: n }
  view: over_hidden is hidden + { limit: 1 }
}
query: named is orders -> by_category
`;

describe("one variant for a rollup", () => {
   let f: PersistedResultFixture;
   let pinned: ReturnType<typeof pinnedOf>;
   let compiles = 0;
   /** The Malloy compiles behind them, as views are left out by depth. */
   let rounds: { mock: { calls: unknown[] } };
   let previous: Parameters<typeof observeCompiles>[0] | undefined;
   beforeAll(async () => {
      f = await persistedResultFixture(MODEL);
      const rollup = [...f.catalog.planned.values()].find(
         (t) => t.origin === "rollup",
      )!;
      pinned = pinnedOf([], {
         [rollup.sourceEntityId]: { tableName: "stored_rollup" },
      });
      rounds = spyOn(
         f.rollups as unknown as { compileBase: () => Promise<unknown> },
         "compileBase",
      );
      previous = observeCompiles({
         started: () => {
            compiles++;
            return () => undefined;
         },
      });
   });
   afterAll(async () => {
      if (previous) observeCompiles(previous);
      await f?.cleanup();
   });

   /** The rollup's table when it answers, else the code it declines with. */
   async function answerOf(queryString: string): Promise<string> {
      try {
         const { databaseTablePath } = await f.rollups.attempt({
            queryString,
            givens: undefined,
            authorRunnable: f.materializer.loadQuery(queryString),
            pinned,
         });
         return databaseTablePath!;
      } catch (error) {
         if (error instanceof LegDecline) return error.code;
         throw error;
      }
   }

   it("answers from the rollup, or declines, by what each query reads", async () => {
      const answers: Record<string, string> = {};
      for (const query of [
         "orders -> by_category",
         "orders -> top",
         "orders -> average",
         "orders -> over_hidden",
         "orders -> { group_by: region; aggregate: aov; nest: by_category, top }",
         "orders -> { group_by: category; aggregate: ratio is total / n }",
         "named",
         "orders -> by_buyer",
         "orders -> top_buyer",
         "orders -> nests_buyers",
         "orders -> top_buyer_east",
         "orders -> largest",
      ]) {
         answers[query] = await answerOf(`run: ${query}`);
      }
      expect(answers).toEqual({
         "orders -> by_category": "stored_rollup",
         "orders -> top": "stored_rollup",
         "orders -> average": "stored_rollup",
         "orders -> over_hidden": "stored_rollup",
         "orders -> { group_by: region; aggregate: aov; nest: by_category, top }":
            "stored_rollup",
         "orders -> { group_by: category; aggregate: ratio is total / n }":
            "stored_rollup",
         named: "stored_rollup",
         "orders -> by_buyer": "rollup_grain_too_coarse",
         "orders -> top_buyer": "rollup_grain_too_coarse",
         "orders -> nests_buyers": "rollup_grain_too_coarse",
         "orders -> top_buyer_east": "rollup_grain_too_coarse",
         "orders -> largest": "rollup_missing_field",
      });
      expect(compiles).toBe(1);
      expect(rounds.mock.calls.length).toBe(6);
   });

   it("holds the views that compile over the rollup, and no other", async () => {
      const { graftScope } = await f.rollups.attempt({
         queryString: "run: orders -> top",
         givens: undefined,
         authorRunnable: f.materializer.loadQuery("run: orders -> top"),
         pinned,
      });
      const orders = graftScope!.modelDef.contents["orders"] as unknown as {
         fields: { type: string; name: string; as?: string }[];
      };
      expect(
         orders.fields
            .filter((field) => field.type === "turtle")
            .map((field) => field.as ?? field.name)
            .sort(),
      ).toEqual(["average", "by_category", "hidden", "over_hidden", "top"]);
   });
});

describe("what does not compile over the rollup is left out alone", () => {
   const fixtures: PersistedResultFixture[] = [];
   afterAll(async () => {
      for (const f of fixtures) await f.cleanup();
   });

   /** For a model with one rollup, what each query on it is answered from. */
   async function answersOf(model: string, queries: string[]) {
      const f = await persistedResultFixture(model);
      fixtures.push(f);
      const rollup = [...f.catalog.planned.values()].find(
         (t) => t.origin === "rollup",
      )!;
      const pinned = pinnedOf([], {
         [rollup.sourceEntityId]: { tableName: "stored_rollup" },
      });
      const out: Record<string, string> = {};
      for (const query of queries) {
         try {
            const { databaseTablePath } = await f.rollups.attempt({
               queryString: `run: ${query}`,
               givens: undefined,
               authorRunnable: f.materializer.loadQuery(`run: ${query}`),
               pinned,
            });
            out[query] = databaseTablePath!;
         } catch (error) {
            if (!(error instanceof LegDecline)) throw error;
            out[query] = "live";
         }
      }
      return out;
   }

   const rows = (fields: string) => `##! experimental { persistence parameters }
source: orders(k::number is 2) is duckdb.sql("""
  SELECT * FROM (VALUES (10, 'A', 'east')) AS t(amount, category, buyer)
""") extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
${fields}
}
`;

   it("a chain of three views whose lowest is left out", async () => {
      expect(
         await answersOf(
            rows(`  view: lowest is { group_by: buyer; aggregate: total }
  view: middle is lowest + { limit: 5 }
  view: highest is middle + { limit: 1 }
  view: fits is { group_by: category; aggregate: total }
  view: over_fits is fits + { limit: 1 }`),
            [
               "orders -> highest",
               "orders -> middle",
               "orders -> fits",
               "orders -> over_fits",
            ],
         ),
      ).toEqual({
         "orders -> highest": "live",
         "orders -> middle": "live",
         "orders -> fits": "stored_rollup",
         "orders -> over_fits": "stored_rollup",
      });
   });

   it("named queries of the file, one of them over a view left out", async () => {
      const model = `${rows(`  view: by_buyer is { group_by: buyer; aggregate: total }
  view: by_category is { group_by: category; aggregate: total }`)}query: fits is orders -> by_category
query: over_left_out is orders -> by_buyer
`;
      expect(
         await answersOf(model, [
            "orders -> by_category",
            "orders -> by_buyer",
            "over_left_out",
         ]),
      ).toEqual({
         "orders -> by_category": "stored_rollup",
         "orders -> by_buyer": "live",
         over_left_out: "live",
      });
   });

   it("a computed measure, with each that reads it", async () => {
      expect(
         await answersOf(
            rows(`  measure: scaled is total * k
  measure: scaled_twice is scaled * 2
  measure: doubled is total * 2
  view: by_scaled is { group_by: category; aggregate: scaled }`),
            [
               "orders -> { group_by: category; aggregate: doubled }",
               "orders -> { group_by: category; aggregate: scaled_twice }",
               "orders -> by_scaled",
            ],
         ),
      ).toEqual({
         "orders -> { group_by: category; aggregate: doubled }":
            "stored_rollup",
         "orders -> { group_by: category; aggregate: scaled_twice }": "live",
         "orders -> by_scaled": "live",
      });
   });
});
