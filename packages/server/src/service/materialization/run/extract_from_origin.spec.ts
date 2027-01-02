// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a build that reads stored tables is told where it is made from the origin
 * (docs/extracts.md, "An extract over a stored source"): each leg that did not answer,
 * the one whose table differs from live and any other, with its codes.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
} from "../../../test_helpers/conformance/package_runner";
import { installSettings } from "../../../test_helpers/settings_env";

const MODEL = `source: raw is duckdb.table("rows.csv")
#(materialize)
source: s is raw extend { primary_key: id dimension: a is k, b is a + 1 }
source: again is s extend { except: a } extend { dimension: a is 100 }
source: rolled is raw extend {
   join_one: again on id = again.id
   #(rollup) grain=["org"]
   measure: n is count()
}
`;

describe("a build from the origin of what reads a stored table", () => {
   let restore: () => void = () => {};
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({
         "rows.csv": "id,k,org\n1,1,x\n2,2,y\n",
         "m.malloy": MODEL,
      });
      fixture = await loader.bind();
   }, 120_000);
   afterAll(async () => {
      await loader?.dispose();
      restore();
   });

   type Read = Parameters<LoadedFixture["pkg"]["storedReadOf"]>;
   const routed = (queryExpression: string) =>
      fixture.pkg.storedReadOf(
         { modelPath: "m.malloy", queryExpression } as unknown as Read[0],
         Object.fromEntries(
            Object.entries(fixture.database).map(([address, entry]) => [
               address,
               {
                  ...entry,
                  physicalTableName: entry.tableName,
                  builtAt: entry.dataAsOf,
               },
            ]),
         ) as unknown as Read[1],
      );

   it("names each leg that did not answer, with its codes", async () => {
      expect(fixture.verdicts).toContain("s:serves");
      for (const [query, skipped] of [
         [
            "again -> { group_by: id, b }",
            ["rollup: does_not_answer", "served: served_copy_column_left_out"],
         ],
         [
            "rolled -> { group_by: org, again.b; aggregate: n }",
            [
               "rollup: rollup_grain_too_coarse",
               "served: served_copy_column_left_out",
            ],
         ],
      ] as const) {
         expect(await routed(query)).toMatchObject({ isLive: true, skipped });
      }
      const stored = await routed("s -> { group_by: id, b }");
      expect(stored).toHaveProperty("sql");
      expect(stored).not.toHaveProperty("isLive");
      expect(stored).not.toHaveProperty("skipped");
   });
});
