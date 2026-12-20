// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the wire build graph's edges: for each shape, the exact
 * `BuildPlan.graphs`, every graph's node order and every node's `dependsOn`
 * in the order the plan writes it, not sorted.
 *
 * Credible reads these edges (`BuildPlanGraphProjector`,
 * `PersistDependencyRecorder`, `ScopedTargets`). They come from Malloy's
 * targets narrowed by each table's structural read set (`targetUpstreams`)
 * and the edges the targets leave out, added from the read set
 * (`withReadEdges`). The hammer goldens hold only four nodes with two or
 * more edges, and the plan-diff sorts `dependsOn` before it compares, so a
 * reordered or dropped edge on a multi-upstream source went unseen.
 *
 * `#(materialize)` on a source is `#(materialize)`'s synonym, so each `p*`
 * source here is a `#(materialize)` table. A stored source whose query
 * refines another inline in its own statement (`pc`, `pq`, `pr`) builds over
 * the refined source's table, as a query over a named refinement of it does
 * (bare_persist_synonym.spec.ts): the refined source is its first upstream,
 * whatever it is itself built on (`pq` over `pa`, `pr` over `pq`). The
 * joins that inline refinement adds are its input's joins, read by its
 * build as a named input's are: each stored side's table is read and named
 * after it (`pc <- pb, pa`, `pq <- pa, pz`, `pr <- pq, pa, pz`). Malloy's
 * target for a refinement written in place may also name the stored sources
 * the refined one is built on, which its build does not read (`pq <- pa,
 * py` over `pa <- py`). An extension (`ma` over
 * `pa`) builds over its parent's table, and so does an inlined join's
 * stored source (`pb` in `ma`): the build reads its table and names it,
 * after the parent (docs/inputs.md, Appendix D, I10); a join the build only
 * references adds none. A
 * persisted view and a rollup on an extension that only inherits its base's
 * declaration read the base's table. A change to any of these is a plan
 * change to list, made here in the commit that says why.
 */

import { afterAll, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { computePackageBuildPlan } from "./build_plan_compile";

const RAW = `##! experimental { persistence composite_sources }
source: raw is duckdb.sql("""SELECT 1 AS id, DATE '2024-01-01' AS d, 'A' AS c""") extend { primary_key: id }
source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""") extend { primary_key: id }
`;

const PA = `#(materialize) name="pa"
source: pa is raw -> { group_by: id, c }
`;
const PB = `#(materialize) name="pb"
source: pb is raw2 -> { group_by: id, e }
`;

/** One graph: each node as `sourceID <- dependsOn, in order`. */
type Graph = string[];

const SHAPES: { name: string; model: string; graphs: Graph[] }[] = [
   {
      name: "a persisted query joining two persisted sources",
      model: `${RAW}${PA}${PB}#(materialize) name="pc"
source: pc is pb extend { join_one: pa on pa.id = id } -> { group_by: id, c is pa.c, e }
`,
      graphs: [["pa <-", "pb <-", "pc <- pb, pa"]],
   },
   {
      name: "a chain of persisted queries, each joining persisted sources",
      model: `${RAW}#(materialize) name="pz"
source: pz is raw2 -> { group_by: id, e }
${PA}#(materialize) name="pq"
source: pq is pa extend { join_one: pz on pz.id = id } -> { group_by: id, e is pz.e }
#(materialize) name="pr"
source: pr is pq extend { join_one: pz on pz.id = id join_one: pa on pa.id = id } -> { group_by: id, c is pa.c, e2 is pz.e }
`,
      graphs: [["pa <-", "pz <-", "pq <- pa, pz", "pr <- pq, pa, pz"]],
   },
   {
      name: "a persisted query refining in place one refined in place from another",
      model: `${RAW}#(materialize) name="py"
source: py is raw -> { group_by: id, c }
#(materialize) name="pa"
source: pa is py extend { dimension: c2 is upper(c) } -> { group_by: id, c2 }
#(materialize) name="pq"
source: pq is pa extend { dimension: c3 is lower(c2) } -> { group_by: id, c2, c3 }
`,
      graphs: [["py <-", "pa <- py", "pq <- pa, py"]],
   },
   {
      // current behaviour, not a requirement — see header
      name: "a #(materialize) chain over a #(materialize) source",
      model: `${RAW}${PA}#(materialize) name="ma"
source: ma is pa extend { where: id > 0 }
#(materialize) name="mb"
source: mb is ma extend { where: id > 1 }
`,
      graphs: [["pa <-", "ma <- pa", "mb <- ma"]],
   },
   {
      name: "a #(materialize) over a #(materialize) source inlining a join to another",
      model: `${RAW}${PA}#(materialize) name="pb"
source: pb is raw2 -> { group_by: id, e } extend { primary_key: id }
#(materialize) name="ma" inline=["pb"]
source: ma is pa extend { join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
`,
      graphs: [["pa <-", "pb <-", "ma <- pa, pb"]],
   },
   {
      name: "a #(materialize) over a #(materialize) source referencing a join to another",
      model: `${RAW}${PA}${PB}#(materialize) name="ma"
source: ma is pa extend { join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
`,
      graphs: [["pa <-", "pb <-", "ma <- pa"]],
   },
   {
      name: "a persisted view and a rollup on an extension that only inherits #(materialize)",
      model: `${RAW}${PA}source: ext is pa extend {
  dimension: c2 is upper(c)
  #(rollup) grain=["c2"]
  measure: n is count()
  #(materialize) name="ev"
  view: by_c2 is { group_by: c2, aggregate: n2 is count() }
}
`,
      graphs: [
         ["pa <-"],
         ["ext__by_c2__view <- pa"],
         ["ext__rollup__c2 <- pa"],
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
