// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization: every content address a run computes for a planned
 * table is the one its plan recorded (`RunPlan.addresses`). The run
 * addresses a table with `computeSourceEntityId` at eleven sites, some with
 * the table's build target and some without (the target then comes from
 * the compile's own lookup), each with the plan's digests, table folds and
 * upstream readings. For every table of these shapes both forms equal the
 * plan's address, a table the plan could not address throws the plan's
 * reason, and the chained plan facts address each table the same way, so
 * the run can read the address from its plan. The shapes cover each fold:
 * a `name=` collision, an `except:` twin, the
 * upstream readings, and gated and given-reading sources.
 */

import { afterEach, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { chainedPlanFacts } from "./build_upstreams";
import { computeSourceEntityId } from "../plan/addressing";
import { compileRunPlan } from "./run_plan";

const RAW = `##! experimental { persistence composite_sources givens }
source: raw is duckdb.sql("""SELECT 1 AS id, DATE '2024-01-01' AS d, 'A' AS c, 2 AS v""") extend { primary_key: id }
source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""") extend { primary_key: id }
`;

const SHAPES: {
   name: string;
   model: string;
   folded?: true;
   /** Sources the run plan must hold, so their addresses are checked. */
   planned?: string[];
}[] = [
   {
      name: "a chain of persisted queries joining persisted sources",
      model: `${RAW}#(materialize) name="pa"
source: pa is raw -> { group_by: id, c }
#(materialize) name="pb"
source: pb is raw2 -> { group_by: id, e }
#(materialize) name="pc"
source: pc is pb extend { join_one: pa on pa.id = id } -> { group_by: id, c is pa.c, e }
`,
   },
   {
      name: "#(materialize) over #(materialize), inlining a join, and a rollup and view",
      model: `${RAW}#(materialize) name="pa"
source: pa is raw -> { group_by: id, c, v } extend { primary_key: id }
#(materialize) name="pb"
source: pb is raw2 -> { group_by: id, e } extend { primary_key: id }
#(materialize) name="ma" inline=["pb"]
source: ma is pa extend { join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
#(materialize) name="mb"
source: mb is ma extend { where: id > 1 }
source: ext is pa extend {
  dimension: c2 is upper(c)
  #(rollup) grain=["c2"]
  measure: n is count()
  #(materialize) name="ev"
  view: by_c2 is { group_by: c2, aggregate: n2 is count() }
}
`,
   },
   {
      name: "two name= tables of one build (the name fold)",
      model: `${RAW}#(materialize) name="t_one"
source: one is raw -> { group_by: id, c }
#(materialize) name="t_two"
source: two is raw -> { group_by: id, c }
`,
      folded: true,
   },
   {
      name: "a database table and its twin's except: projection",
      model: `${RAW}#(materialize) name="db_t"
source: db_t is raw -> { group_by: id, c, d }
#(materialize) name="db_x"
source: db_x is raw -> { group_by: id, c, d } extend { except: d }
`,
      planned: ["db_t", "db_x"],
   },
   {
      name: "gated and given-reading sources",
      model: `${RAW}given:
  SUB :: string
#(access_filter) c = $SUB
#(materialize) name="gated"
source: gated is raw -> { group_by: c, id }
#(materialize) name="reads_given"
source: reads_given is raw -> { where: c = $SUB; group_by: id }
#(materialize) storage="lake"
source: open_lake is raw -> { group_by: c, d }
#(access_filter) c = $SUB
source: gated_entry is open_lake extend {}
`,
   },
];

/** The address `compute` returns, or the message it throws. */
function attempt(compute: () => string): string | { unaddressable: string } {
   try {
      return compute();
   } catch (err) {
      return {
         unaddressable: err instanceof Error ? err.message : String(err),
      };
   }
}

describe("every address a run computes is its plan's", () => {
   const packages = tempBuildPlanPackages();
   afterEach(() => packages.cleanup());

   for (const shape of SHAPES) {
      it(shape.name, async () => {
         const { runPlan } = await compileRunPlan(
            await packages.create(shape.model),
         );
         const ids = Object.keys(runPlan.tables);
         expect(ids.length).toBeGreaterThan(0);
         if (shape.planned) {
            const names = ids.map((id) => runPlan.tables[id].source.name);
            expect(names).toEqual(expect.arrayContaining(shape.planned));
         }
         if (shape.folded) {
            expect(
               Object.keys(runPlan.tableFolds ?? {}).length,
            ).toBeGreaterThan(0);
         }
         // Without the plan's addresses, so the facts compute their own.
         const facts = chainedPlanFacts({
            tables: runPlan.tables,
            connectionDigests: runPlan.connectionDigests,
            tableFolds: runPlan.tableFolds,
            upstreamSchemas: runPlan.upstreamSchemas,
         });
         for (const id of ids) {
            const { source, target } = runPlan.tables[id];
            const planned = runPlan.addresses?.[id];
            expect(planned).toBeDefined();
            const args = [
               runPlan.connectionDigests,
               runPlan.tableFolds,
               runPlan.upstreamSchemas,
            ] as const;
            const withTarget = attempt(() =>
               computeSourceEntityId(source, args[0], target, args[1], args[2]),
            );
            const byLookup = attempt(() =>
               computeSourceEntityId(
                  source,
                  args[0],
                  undefined,
                  args[1],
                  args[2],
               ),
            );
            expect({ id, address: withTarget }).toEqual({
               id,
               address: planned!,
            });
            expect({ id, address: byLookup }).toEqual({
               id,
               address: planned!,
            });
            expect({ id, address: facts.addressBySourceId[id] }).toEqual({
               id,
               address: typeof planned === "string" ? planned : undefined,
            });
         }
      });
   }
});
