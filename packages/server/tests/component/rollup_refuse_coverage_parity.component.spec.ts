// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An unbuilt `freshness.fallback="refuse"` rollup refuses exactly the queries
 * its table would answer (docs/inputs.md, §5: a query the rollup cannot
 * answer falls to its base). Over a set of query shapes, the verdict with no
 * table (refused, or answered by the base) matches the verdict once the
 * rollup is built (served by the rollup, or not).
 */

import { afterEach, describe, expect, it } from "bun:test";
import {
   freshLoadPool,
   loadFixture,
   type Outcome,
} from "../../src/test_helpers/conformance/package_runner";

const HEAD = "##! experimental { persistence composite_sources }";

/** Rollup at grain `category`. */
const BY_CATEGORY = `${HEAD}
source: orders is duckdb.sql("SELECT 10 AS order_id, 'A' AS category, 5 AS amount UNION ALL SELECT 11, 'B', 7") extend {
   primary_key: order_id
   #(rollup) grain=["category"] freshness.window="1h" freshness.fallback="refuse"
   measure: total is amount.sum()
}
`;

/** Rollup whose grain holds a fan-out dimension, `items.kind`. */
const FAN_OUT = `${HEAD}
source: items is duckdb.sql("SELECT 1 AS item_id, 10 AS order_id, 'k' AS kind UNION ALL SELECT 2, 10, 'j'") extend {
   primary_key: item_id
}
source: orders is duckdb.sql("SELECT 10 AS order_id, 'A' AS category, 5 AS amount UNION ALL SELECT 11, 'B', 7") extend {
   primary_key: order_id
   join_many: items on items.order_id = order_id
   #(rollup) grain=["category", "items.kind"] freshness.window="1h" freshness.fallback="refuse"
   measure: total is amount.sum()
}
`;

const SHAPES: [model: string, label: string, query: string][] = [
   [BY_CATEGORY, "select", "run: orders -> { select: category }"],
   [BY_CATEGORY, "index", "run: orders -> { index: category }"],
   [
      BY_CATEGORY,
      "own aggregate",
      "run: orders -> { group_by: category; aggregate: n is count() }",
   ],
   [
      BY_CATEGORY,
      "aggregating having",
      "run: orders -> { group_by: category; aggregate: total; having: count() > 0 }",
   ],
   [
      BY_CATEGORY,
      "nested aggregate",
      "run: orders -> { group_by: category; nest: x is { aggregate: n is count() } }",
   ],
   [
      BY_CATEGORY,
      "covered",
      "run: orders -> { group_by: category; aggregate: total }",
   ],
   [
      BY_CATEGORY,
      "field outside the grain",
      "run: orders -> { group_by: amount; aggregate: total }",
   ],
   [
      FAN_OUT,
      "fan-out dimension left out",
      "run: orders -> { group_by: category; aggregate: total }",
   ],
   [
      FAN_OUT,
      "fan-out covered",
      "run: orders -> { group_by: category, items.kind; aggregate: total }",
   ],
];

/** Refused (no table), or answered: by whom, once built. */
function refused(o: Outcome): boolean {
   return "error" in o;
}

function servedByRollup(o: Outcome): boolean {
   if ("error" in o) throw new Error(o.error);
   return o.answer.servedBy === "rollup";
}

describe("an unbuilt refuse rollup refuses only what its table would answer", () => {
   afterEach(async () => {
      await freshLoadPool();
   });

   for (const model of [BY_CATEGORY, FAN_OUT]) {
      const shapes = SHAPES.filter(([m]) => m === model);
      it(
         `matches the built verdict for: ${shapes.map(([, l]) => l).join(", ")}`,
         async () => {
            await freshLoadPool();
            const loader = await loadFixture({ "m.malloy": model });
            try {
               const unbuilt: Record<string, boolean> = {};
               for (const [, label, query] of shapes) {
                  unbuilt[label] = refused(await loader.run("m.malloy", query));
               }
               const fixture = await loader.bind({ includeRollups: true });
               const built: Record<string, boolean> = {};
               for (const [, label, query] of shapes) {
                  built[label] = servedByRollup(
                     await fixture.run("m.malloy", query),
                  );
               }
               expect(unbuilt).toEqual(built);
               // The parity is not vacuous: each model has a covered shape.
               expect(Object.values(built)).toContain(true);
               expect(Object.values(built)).toContain(false);
            } finally {
               await loader.dispose();
            }
         },
         { timeout: 120000 },
      );
   }
});
