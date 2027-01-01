// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A rollup answers a query in a file that reads the rollup's file through
 * another file too, when its source has a view the rollup cannot hold.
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
