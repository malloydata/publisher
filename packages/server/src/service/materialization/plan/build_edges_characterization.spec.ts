// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the wire build graph's edges: for each shape, the exact
 * `BuildPlan.graphs`, every graph's node order and every node's `dependsOn`
 * in the order the plan writes it, not sorted.
 *
 * Credible reads these edges (`BuildPlanGraphProjector`,
 * `PersistDependencyRecorder`, `ScopedTargets`). They come from Malloy's
 * targets narrowed by each table's structural read set (`targetUpstreams`),
 * the persist leg's nearest stored upstreams (`persistUpstreams`), and the
 * edges the targets leave out, added from the read set (`withReadEdges`). The
 * hammer goldens hold only four nodes with two or more edges, and the
 * plan-diff sorts `dependsOn` before it compares, so a reordered or dropped
 * edge on a multi-upstream source went unseen. These shapes pin it: a
 * persisted query over two persisted sources, a chain of them, a rollup and a
 * persisted view reading two through a join, a `#(materialize)` chain over a
 * `#@ persist` table, a `#(materialize)` that inlines a join to a second
 * persisted source (and one that only references it), and a persisted view
 * and a rollup on an extension that only inherits `#@ persist` (no table of
 * its own, so its edge is to the base).
 *
 * The `#(materialize)` that inlines `pb` lists `pa` and `pb`: its build reads
 * `pb`'s table, an edge Malloy's targets drop (it files `ma` with `pa`, whose
 * persist `ma` inherits, and keeps only the dependencies they share), which
 * the plan adds (`withReadEdges`). One that references `pb` reads
 * it only at query time, so its build lists only `pa`. Recorded as the plan
 * is today: a `#(materialize)` chain over a `#@ persist` source lists that
 * source in two graphs. A change to any of these is a plan change to list,
 * made here in the commit that says why.
 */

import { afterAll, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { computePackageBuildPlan } from "./build_plan_compile";

const RAW = `##! experimental { persistence composite_sources }
source: raw is duckdb.sql("""SELECT 1 AS id, DATE '2024-01-01' AS d, 'A' AS c""") extend { primary_key: id }
source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""") extend { primary_key: id }
`;

const PA = `#@ persist name="pa"
source: pa is raw -> { group_by: id, c }
`;
const PB = `#@ persist name="pb"
source: pb is raw2 -> { group_by: id, e }
`;

/** One graph: each node as `sourceID <- dependsOn, in order`. */
type Graph = string[];

const SHAPES: { name: string; model: string; graphs: Graph[] }[] = [
   {
      name: "a persisted query joining two persisted sources",
      model: `${RAW}${PA}${PB}#@ persist name="pc"
source: pc is pb extend { join_one: pa on pa.id = id } -> { group_by: id, c is pa.c, e }
`,
      graphs: [["pa <-", "pb <-", "pc <- pa, pb"]],
   },
   {
      name: "a chain of persisted queries, each joining persisted sources",
      model: `${RAW}#@ persist name="pz"
source: pz is raw2 -> { group_by: id, e }
${PA}#@ persist name="pq"
source: pq is pa extend { join_one: pz on pz.id = id } -> { group_by: id, e is pz.e }
#@ persist name="pr"
source: pr is pq extend { join_one: pz on pz.id = id join_one: pa on pa.id = id } -> { group_by: id, c is pa.c, e2 is pz.e }
`,
      graphs: [["pa <-", "pz <-", "pq <- pa, pz", "pr <- pa, pq, pz"]],
   },
   {
      name: "a rollup over a source joining two persisted sources",
      model: `${RAW}${PA}${PB}source: r is pb extend {
  join_one: pa on pa.id = id
  #(rollup) grain=["e"]
  measure: n is count()
}
`,
      graphs: [["r__rollup__e <- pa, pb"], ["pa <-", "pb <-"]],
   },
   {
      name: "a persisted view over a join of two persisted sources",
      model: `${RAW}${PA}${PB}source: v is pb extend {
  join_one: pa on pa.id = id
  #(materialize) name="vv"
  view: by_c is { group_by: pa.c, aggregate: n is count() }
}
`,
      graphs: [["v__by_c__view <- pa, pb"], ["pa <-", "pb <-"]],
   },
   {
      // current behaviour, not a requirement — see header
      name: "a #(materialize) chain over a #@ persist source",
      model: `${RAW}${PA}#(materialize) name="ma"
source: ma is pa extend { where: id > 0 }
#(materialize) name="mb"
source: mb is ma extend { where: id > 1 }
`,
      graphs: [["pa <-", "ma <- pa", "mb <- ma"], ["pa <-"]],
   },
   {
      name: "a #(materialize) over a #@ persist source inlining a join to another",
      model: `${RAW}${PA}#@ persist name="pb"
source: pb is raw2 -> { group_by: id, e } extend { primary_key: id }
#(materialize) name="ma" inline=["pb"]
source: ma is pa extend { join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
`,
      graphs: [
         ["pa <-", "pb <-", "ma <- pa, pb"],
         ["pa <-", "pb <-"],
      ],
   },
   {
      name: "a #(materialize) over a #@ persist source referencing a join to another",
      model: `${RAW}${PA}${PB}#(materialize) name="ma"
source: ma is pa extend { join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
`,
      graphs: [
         ["pa <-", "pb <-", "ma <- pa"],
         ["pa <-", "pb <-"],
      ],
   },
   {
      name: "a persisted view and a rollup on an extension that only inherits #@ persist",
      model: `${RAW}${PA}source: ext is pa extend {
  dimension: c2 is upper(c)
  #(rollup) grain=["c2"]
  measure: n is count()
  #(materialize) name="ev"
  view: by_c2 is { group_by: c2, aggregate: n2 is count() }
}
`,
      graphs: [
         ["ext__by_c2__view <- pa"],
         ["ext__rollup__c2 <- pa"],
         ["pa <-"],
      ],
   },
];

/** `id` without its `@<file>` part. */
const nameOf = (id: string) => id.split("@")[0];

/**
 * A rollup's generated name ends in `__<8 hex>`, a digest of its inputs. The
 * graphs compare the name without it, so a change to what the digest hashes
 * does not move this gate; that the suffix is there is asserted on its own.
 */
const ROLLUP_SUFFIX = /^(.+__rollup__.+)__[0-9a-f]{8}$/;
const stableNameOf = (id: string) => {
   const name = nameOf(id);
   return ROLLUP_SUFFIX.exec(name)?.[1] ?? name;
};

describe("the wire build graph's edges, in the order the plan writes them", () => {
   const packages = tempBuildPlanPackages();
   afterAll(() => packages.cleanup());

   for (const shape of SHAPES) {
      it(shape.name, async () => {
         const pkg = await packages.create(shape.model);
         const outcome = await computePackageBuildPlan(pkg);
         expect(Object.keys(outcome.plan?.refusedSources ?? {})).toEqual([]);
         expect(outcome.plan?.omittedSources ?? []).toEqual([]);
         // Every rollup keeps its digest suffix, which the graphs leave out.
         for (const graph of outcome.plan?.graphs ?? []) {
            for (const node of graph.nodes.flat()) {
               const name = nameOf(node.sourceID);
               if (name.includes("__rollup__")) {
                  expect(name).toMatch(ROLLUP_SUFFIX);
               }
            }
         }
         const graphs = (outcome.plan?.graphs ?? []).map((graph) =>
            graph.nodes.flatMap((level) =>
               level.map((node) =>
                  `${stableNameOf(node.sourceID)} <- ${(node.dependsOn ?? []).map(stableNameOf).join(", ")}`.trimEnd(),
               ),
            ),
         );
         expect(graphs).toEqual(shape.graphs);
      });
   }
});
