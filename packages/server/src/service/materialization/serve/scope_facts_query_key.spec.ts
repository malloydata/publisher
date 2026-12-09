// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Recording a bind's scope facts (`scope_facts.ts`) walks every named
 * source's gate reads once per bound set it reads, and each walk looks up
 * the stored upstream of every field it resolves by that source's query
 * (`reads/stored_upstream.ts`). A query-shaped source's query is the whole
 * IR of the query it runs, so a walk that serializes it per lookup costs
 * fields × sources × bound sets serializations of every query: on a package
 * of many query-shaped persisted sources bound one table per set, the
 * recording runs for minutes and holds gigabytes of JSON. Each query object
 * must be serialized at most once, however many bound sets and fields ask
 * about it. The count is asserted, not the time, so it cannot flake.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type ModelDef,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { makeSnapshot } from "../domain/binding";
import {
   recordScopeFacts,
   scopeFactsOf,
   takeScopeFactWalksForTesting,
} from "./scope_facts";

const ROOT = testFileURL("scope-facts-query-key/");
const FACTS = 3;
const ROLLUPS = 24;
const VIEW_MODELS = 2;
const REGIONS = ["north", "south", "east", "west"];

const fact = (k: number) => `source: fact_${k} is duckdb.sql("""
  SELECT i AS id,
    (['north','south','east','west'])[1 + i % 4] AS region,
    (['books','games','garden','tools','toys'])[1 + i % 5] AS category,
    (['web','store','partner'])[1 + i % 3] AS channel,
    (i * 37 % 997)::DOUBLE AS amount,
    (i * 13 % 101)::DOUBLE AS cost
  FROM range(${100 + k}) t(i)
""")
`;

/**
 * A persisted query-shaped source with a wide query (a scoped stage, many
 * outputs), and the extensions a package layers on one: each carries the
 * query unchanged, so resolving its fields looks the query up again.
 */
const rollup = (i: number) => `#@ persist storage="lake" name="qk_r${i}"
source: r${i} is fact_${i % FACTS} -> {
  where: region = '${REGIONS[i % REGIONS.length]}' and amount > ${i}
  group_by: category, channel, region
  aggregate:
    n is count()
    amt is amount.sum()
    amt_avg is amount.avg()
    amt_max is amount.max()
    cst is cost.sum()
    cst_avg is cost.avg()
    margin is sum(amount - cost)
}

#(access_filter) channel = $CHANNEL
source: r${i}_gated is r${i} extend {
  dimension: label is concat(category, '/', channel)
  measure:
    total is amt.sum()
    total_cost is cst.sum()
}

source: r${i}_scoped is r${i}_gated extend {
  where: category != 'none'
  measure: rows is n.sum()
}
`;

const FILES: Record<string, string> = {
   "base.malloy": `##! experimental { givens persistence }
given: CHANNEL :: string

${Array.from({ length: FACTS }, (_, k) => fact(k)).join("\n")}`,
   "rollups.malloy": `##! experimental { givens persistence }
import "base.malloy"

${Array.from({ length: ROLLUPS }, (_, i) => rollup(i)).join("\n")}`,
   ...Object.fromEntries(
      Array.from({ length: VIEW_MODELS }, (_, j) => [
         `views_${j}.malloy`,
         `##! experimental { givens persistence }
import "rollups.malloy"

source: view_${j} is r${j}_scoped extend {
  view: top is { group_by: label; aggregate: total, rows; limit: 5 }
}
`,
      ]),
   ),
};

/** Every query object a model's named sources carry, by identity. */
function queryObjects(modelDef: ModelDef): Set<object> {
   const out = new Set<object>();
   for (const c of Object.values(modelDef.contents)) {
      const q = (c as { query?: unknown }).query;
      if (q !== null && typeof q === "object") out.add(q);
   }
   return out;
}

describe("recording scope facts over many query-shaped bound sources", () => {
   let duckdb: DuckDBConnection;
   const models: ModelDef[] = [];

   beforeAll(async () => {
      duckdb = new DuckDBConnection("duckdb");
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(
            new Map(
               Object.entries(FILES).map(([name, text]) => [
                  `${ROOT}${name}`,
                  text,
               ]),
            ),
         ),
         connections: new FixedConnectionMap(
            new Map([["duckdb", duckdb]]),
            "duckdb",
         ),
      });
      for (let j = 0; j < VIEW_MODELS; j++) {
         const model = await runtime
            .loadModel(new URL(`${ROOT}views_${j}.malloy`), {
               importBaseURL: new URL(ROOT),
            })
            .getModel();
         models.push(model._modelDef);
      }
   });

   afterAll(async () => {
      await duckdb.close();
   });

   it("serializes each query object at most once, however many bound sets and fields ask about it", async () => {
      const rollupIDs = Array.from({ length: ROLLUPS }, (_, i) => {
         const id = (models[0].contents[`r${i}`] as { sourceID?: string })
            ?.sourceID;
         expect(typeof id).toBe("string");
         return id as string;
      });
      // One bound set per persisted source, as a table-name manifest binds
      // them, and a lane that re-roots them all.
      const snapshot = makeSnapshot(
         rollupIDs.map(
            (id, i) => ({ sourceIDs: [id], virtualHandle: `h${i}` }) as never,
         ),
      );
      const lane = {
         stored: new Set(rollupIDs),
         rerooted: new Set(rollupIDs),
      };
      const queries = new Set<object>();
      for (const modelDef of models) {
         for (const q of queryObjects(modelDef)) queries.add(q);
      }
      expect(queries.size).toBeGreaterThanOrEqual(ROLLUPS);

      const calls = new Map<object, number>();
      const stringify = spyOn(JSON, "stringify");
      const runtimes = models.map(() => ({}));
      try {
         takeScopeFactWalksForTesting();
         for (const [j, modelDef] of models.entries()) {
            await recordScopeFacts(runtimes[j], { modelDef, snapshot, lane });
         }
         for (const [value] of stringify.mock.calls) {
            if (value !== null && typeof value === "object") {
               if (queries.has(value)) {
                  calls.set(value, (calls.get(value) ?? 0) + 1);
               }
            }
         }
      } finally {
         stringify.mockRestore();
      }

      for (const runtime of runtimes) {
         expect(scopeFactsOf(runtime, snapshot)).toBeDefined();
      }
      // The walks looked queries up, over more than one bound set: the
      // count below is not met by recording nothing.
      const { walked } = takeScopeFactWalksForTesting();
      expect(walked).toBeGreaterThan(ROLLUPS);
      expect(calls.size).toBeGreaterThan(0);
      const most = Math.max(...calls.values());
      const total = [...calls.values()].reduce((a, b) => a + b, 0);
      expect({ most, total }).toEqual({ most: 1, total: calls.size });
      expect(total).toBeLessThanOrEqual(queries.size);
   });
});
