// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A rollup over stored bases records, and requires, only the bases its
 * compiled build SQL reads (rollup_compile.ts, `basesRead`): its source's
 * declared stored bases are the upper bound, not the set. A base the source
 * only joins, with no field of the rollup's build reading it, is neither an
 * upstream of the rollup's table nor an edge of the plan; a base read only
 * by a `where:` or by a gate the rollup keeps is both. The rollup's own
 * content address is its author rows' SQL, which a join no field reads
 * leaves unchanged (Malloy prunes it), so trimming moves no address. A gate
 * the rollup keeps reads only its base's own dimensions (a gate reading
 * through a join refuses the rollup, rollup_gate_wording.spec.ts), so it
 * never reads a joined base on its own. The run's side, a rollup built while
 * an unread base's table is missing, is pinned in
 * rollup_reads_only.component.spec.ts.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";
import { planAddresses } from "./addressing";

const HEAD = `##! experimental { persistence }
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")
source: regions_raw is duckdb.sql("""select 'x' as region, 'X' as label""")
source: zones_raw is duckdb.sql("""select 'x' as region, 'Z' as zone""")

#(materialize)
source: orders is raw extend { dimension: k is 1 }

#(materialize)
source: regions is regions_raw extend { primary_key: region }

#(materialize)
source: zones is zones_raw extend { primary_key: region }
`;

const packages = planPackages();
const name = (id: string) => id.split("@")[0] as string;

async function planOf(model: string) {
   const { c } = await packages.plan({ "m.malloy": model });
   const plan = derivePackagePlan(c, null).plan!;
   const rollup = Object.entries(c.tables).find(([, t]) => t.kind === "rollup");
   const over = (
      rollup?.[1] as
         | {
              overStoredBase?: {
                 rerootedSourceID?: string;
                 alsoOver?: readonly { rerootedSourceID: string }[];
                 upstreamSourceIDs?: readonly string[];
              };
           }
         | undefined
   )?.overStoredBase;
   const edges = Object.fromEntries(
      (plan.graphs ?? []).flatMap((g) =>
         g.nodes
            .flat()
            .map((n) => [n.sourceID, (n.dependsOn ?? []).map(name).sort()]),
      ),
   ) as Record<string, string[]>;
   return {
      refused: Object.values(plan.refusedSources ?? {}).map(
         (r) => (r as { name: string }).name,
      ),
      upstreams: (over?.upstreamSourceIDs ?? []).map(name),
      rerooted: [
         over?.rerootedSourceID,
         ...(over?.alsoOver ?? []).map((b) => b.rerootedSourceID),
      ].flatMap((id) => (id === undefined ? [] : [name(id)])),
      edges: rollup ? edges[rollup[0]] : undefined,
      address: rollup ? planAddresses(c)[rollup[0]] : undefined,
   };
}

describe("a rollup over a source joining stored bases", () => {
   it("records and requires only the base its SQL reads", async () => {
      const got = await planOf(`${HEAD}
source: both is orders extend {
  join_one: r is regions on r.region = region
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`);
      expect(got.refused).toEqual([]);
      expect(got.upstreams).toEqual(["orders"]);
      expect(got.rerooted).toEqual(["orders"]);
      expect(got.edges).toEqual(["orders"]);
   });

   it("records a base its SQL reads only through a where:", async () => {
      const got = await planOf(`${HEAD}
source: both is orders extend {
  join_one: r is regions on r.region = region
  join_one: z is zones on z.region = region
  where: r.label = 'X'
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`);
      expect(got.refused).toEqual([]);
      expect(got.upstreams).toEqual(["orders", "regions"]);
      expect(got.rerooted).toEqual(["orders", "regions"]);
      expect(got.edges).toEqual(["orders", "regions"]);
   });

   it("records only the base it extends when the base it joins is unread (roles swapped)", async () => {
      const got = await planOf(`${HEAD}
source: both is regions extend {
  join_one: o is orders on o.region = region
  #(rollup) grain=["label"]
  measure: n is count()
}
`);
      expect(got.refused).toEqual([]);
      expect(got.upstreams).toEqual(["regions"]);
      expect(got.rerooted).toEqual(["regions"]);
      expect(got.edges).toEqual(["regions"]);
   });

   // The upstream comparison is what fails on revert. The address hashes
   // the text, so the join written in it moves the address.
   it("records no upstream for an unread join, whose text moves the address", async () => {
      const joined = await planOf(`${HEAD}
source: both is orders extend {
  join_one: r is regions on r.region = region
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`);
      const alone = await planOf(`${HEAD}
source: both is orders extend {
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`);
      expect(joined.address).toBeDefined();
      expect(alone.address).toBeDefined();
      expect(joined.address).not.toBe(alone.address);
      expect(joined.upstreams).toEqual(alone.upstreams);
   });
});
