// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table answers a query by the files that the asked one imports: the
 * rollup's through another file too, when its source has a view the rollup cannot
 * hold; and a `where:` that its source takes from a file which the asked one
 * does not import.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { type HeldServer, heldServer } from "../../../test_helpers/held_server";
import { unrecordedAudit } from "../../governance/access_record";

const STORES = `##! experimental.givens
given: REGIONS :: string[]
source: shops is warehouse.table('orders')
source: orders is warehouse.table('orders') extend {
   measure: n is count()
   view: by_region is { group_by: region; aggregate: n; order_by: region }
   view: first_region is by_region + { limit: 1 }
   #(rollup) grain=["region"] freshness.window="1h" freshness.fallback="refuse"
   measure: total is amount.sum()
}
#(access_filter) region in $REGIONS
source: scoped is warehouse.table('orders') extend {
   measure: n is count()
   view: by_region is { group_by: region; aggregate: n }
   #(rollup) grain=["region"]
   measure: total is amount.sum()
}
`;
const BETWEEN = `import "stores.malloy"
source: between is shops extend { dimension: twice is amount * 2 }
`;
const TOTALS = "{ group_by: region; aggregate: total; order_by: region }";

describe("a rollup in a file that two imports reach", () => {
   let held: HeldServer;
   beforeAll(async () => {
      held = await heldServer();
      await held.server.publish({
         "stores.malloy": STORES,
         "between.malloy": BETWEEN,
         "one.malloy": `import "stores.malloy"\n`,
         "two.malloy": `import "stores.malloy"\nimport "between.malloy"\n`,
      });
      await held.server.build();
   }, 60_000);
   afterAll(() => held?.close());

   /** What `model` answers, and from where. */
   async function answer(
      model: string,
      query: string,
      givens?: Record<string, string[]>,
   ) {
      const pkg = await held.server.loaded();
      const { servedFrom, compactResult } = await pkg["withModels"](
         [model],
         ([each]) =>
            each!.runQuery(unrecordedAudit(), {
               query,
               ...(givens && { givens }),
            }),
      );
      return { servedFrom, rows: compactResult as unknown };
   }

   const cases: [string, string, Record<string, string[]> | undefined][] = [
      ["a query it covers", `run: orders -> ${TOTALS}`, undefined],
      [
         "one behind a row filter",
         `run: scoped -> ${TOTALS}`,
         { REGIONS: ["east"] },
      ],
   ];
   for (const [what, query, givens] of cases) {
      it(`answers ${what}, as through one import`, async () => {
         const one = await answer("one.malloy", query, givens);
         expect(one.servedFrom).toBe("database");
         expect(await answer("two.malloy", query, givens)).toEqual(one);
      });
   }

   it("leaves the view it cannot hold to the source", async () => {
      const query = "run: orders -> by_region";
      const one = await answer("one.malloy", query);
      expect(one.servedFrom).not.toBe("database");
      expect(await answer("two.malloy", query)).toEqual(one);
   });
});

const BASE = `source: shops is warehouse.table('orders')
source: plain is warehouse.table('orders') extend { where: region != 'west' }
source: joined is warehouse.table('orders') extend {
   join_one: same is warehouse.table('orders') -> { select: id, region } on id = same.id
   where: same.region != 'west'
}
`;
const extending = (name: string, base: string, extra = "") =>
   `source: ${name} is ${base} extend {
   ${extra}
   #(rollup) grain=["region"]
   measure: total is amount.sum()
   #(materialize)
   view: totals is { group_by: region; aggregate: summed is amount.sum() }
}
`;
const EXTENDS = `import "base.malloy"
source: other_shops is warehouse.table('orders')
${extending("whole", "plain")}${extending(
   "with_a_view_it_cannot_hold",
   "plain",
   `measure: n is count()
   view: by_region is { group_by: region; aggregate: n }`,
)}${extending("filtered_through_a_join", "joined")}source: renamed is whole
`;

describe("a stored table of a source whose where: is from a file the asked one does not import", () => {
   let held: HeldServer;
   beforeAll(async () => {
      held = await heldServer();
      await held.server.publish({
         "base.malloy": BASE,
         "extends.malloy": EXTENDS,
         "between.malloy": `import "extends.malloy"
source: between is other_shops extend { dimension: twice is amount * 2 }
`,
         "one.malloy": `import "extends.malloy"\n`,
         "two.malloy": `import "extends.malloy"\nimport "between.malloy"\n`,
      });
      await held.server.build();
   }, 60_000);
   afterAll(() => held?.close());

   async function answer(model: string, query: string) {
      const pkg = await held.server.loaded();
      const { servedFrom, compactResult } = await pkg["withModels"](
         [model],
         ([each]) => each!.runQuery(unrecordedAudit(), { query }),
      );
      return { servedFrom, rows: compactResult as unknown };
   }

   for (const model of ["one.malloy", "two.malloy"]) {
      for (const source of [
         "whole",
         "with_a_view_it_cannot_hold",
         "filtered_through_a_join",
         "renamed",
      ]) {
         it(`answers ${source} in ${model}, without the rows left out`, async () => {
            expect(
               await answer(
                  model,
                  `run: ${source} -> { group_by: region; aggregate: total }`,
               ),
            ).toEqual({
               servedFrom: "database",
               rows: [{ region: "east", total: 40 }],
            });
            // A rename does not read the stored view of what it renames.
            if (source === "renamed") return;
            expect(await answer(model, `run: ${source} -> totals`)).toEqual({
               servedFrom: "database",
               rows: [{ region: "east", summed: 40 }],
            });
         });
      }

      it(`refuses a query that defines the filter's field again, in ${model}`, async () => {
         const query = `run: whole extend { except: region } extend { dimension: region is 'x' } -> { group_by: region; aggregate: total }`;
         await expect(answer(model, query)).rejects.toThrow(/Access denied/);
      });
   }
});
