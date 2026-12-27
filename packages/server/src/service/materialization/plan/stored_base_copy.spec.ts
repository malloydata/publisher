// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A downstream (a rollup, a persisted view) over a database `#(materialize)`
 * source builds from that source's stored table (stored_base_copy.ts): its
 * plan entry re-roots the base on its generated build source and depends on
 * the base's table, never recomputing it from raw. A downstream that reaches
 * several such sources re-roots each, and depends on every one's table.
 * The other reasons a base does not qualify are pinned in
 * downstream_refusals.spec.ts and persisted_view_over_stored.spec.ts.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";

const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")
source: regions is duckdb.sql("""select 'x' as region, 'X' as label""") extend {
  primary_key: region
}
`;

const packages = planPackages();

async function planOf(model: string) {
   const { c } = await packages.plan({ "m.malloy": model });
   const plan = derivePackagePlan(c, null).plan!;
   const name = (id: string) => id.split("@")[0];
   return {
      refused: Object.values(plan.refusedSources ?? {}) as {
         name: string;
         reason: string;
         message: string;
      }[],
      table: (prefix: string) =>
         Object.values(c.tables).find((t) => t.source.name.startsWith(prefix)),
      /** Each planned table's upstream edges, by name. */
      edges: Object.fromEntries(
         (plan.graphs ?? []).flatMap((g) =>
            g.nodes
               .flat()
               .map((n) => [name(n.sourceID), (n.dependsOn ?? []).map(name)]),
         ),
      ) as Record<string, string[]>,
   };
}

describe("a downstream over a database #(materialize) source", () => {
   for (const [what, downstream, prefix] of [
      [
         "a rollup",
         `#(materialize)
source: base is raw extend {
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}`,
         "base__rollup__cat__",
      ],
      [
         "a persisted view",
         `#(materialize)
source: base is raw extend {
  measure: total is amt.sum()
  #(materialize)
  view: by_cat is { group_by: cat; aggregate: total }
}`,
         "base__by_cat__view",
      ],
   ] as const) {
      it(`builds ${what} from the base's table, re-rooted on its build source`, async () => {
         const { refused, table, edges } = await planOf(
            `${RAW}\n${downstream}`,
         );
         expect(refused).toEqual([]);
         const t = table(prefix) as
            | {
                 overStoredBase?: {
                    baseBuildSource?: unknown;
                    rerootedSourceID?: string;
                    upstreamSourceIDs?: readonly string[];
                 };
              }
            | undefined;
         expect(t).toBeDefined();
         expect(t?.overStoredBase?.baseBuildSource).toBeDefined();
         expect(t?.overStoredBase?.rerootedSourceID?.split("@")[0]).toBe(
            "base",
         );
         const own = Object.keys(edges).find((n) => n.startsWith(prefix))!;
         expect(edges[own]).toEqual(["base"]);
      });
   }

   it("builds over every one it reaches, re-rooting each", async () => {
      const { refused, table, edges } = await planOf(`${RAW}
#(materialize)
source: m1 is raw extend { dimension: k is 1 }

#(materialize)
source: m2 is regions extend { dimension: k2 is 1 }

source: both is m1 extend {
  join_one: r is m2 on r.region = region
  measure: total is amt.sum()
  #(materialize)
  view: by_cat is { group_by: cat, r.label; aggregate: total }
}
`);
      expect(refused).toEqual([]);
      const over = (
         table("both__by_cat__view") as
            | {
                 overStoredBase?: {
                    rerootedSourceID?: string;
                    alsoOver?: readonly { rerootedSourceID: string }[];
                    upstreamSourceIDs?: readonly string[];
                 };
              }
            | undefined
      )?.overStoredBase;
      const name = (id: string) => id.split("@")[0];
      expect(over?.upstreamSourceIDs?.map(name)).toEqual(["m1", "m2"]);
      expect(
         [
            over?.rerootedSourceID,
            ...(over?.alsoOver ?? []).map((b) => b.rerootedSourceID),
         ].map((id) => name(id ?? "")),
      ).toEqual(["m1", "m2"]);
      expect(edges["both__by_cat__view"]).toEqual(["m1", "m2"]);
   });
});
