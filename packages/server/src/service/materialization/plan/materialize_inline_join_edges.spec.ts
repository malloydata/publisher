// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source's edges to the stored tables its build reads: the
 * parent it extends, and an inlined join's stored source, `#(materialize)` or
 * its `#(materialize)` synonym, whose table the build reads rather than its
 * warehouse SQL (docs/inputs.md, Appendix D, I10). A reference join is read
 * only at query time, so it adds no edge.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";

const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""") extend { primary_key: id }
source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""") extend { primary_key: id }
#(materialize) name="pa"
source: pa is raw -> { group_by: id, c }
`;

/** `pb`, a stored source written with `#(materialize)`. */
const pb = () => `#(materialize) name="pb"
source: pb is raw2 -> { group_by: id, e } extend { primary_key: id }
`;

const packages = planPackages();

/** The sources a build plans, by name. */
const builtNames = (c: {
   builds: { order: string[] }[];
   tables: Record<string, { source: { name: string } }>;
}) => c.builds.flatMap((b) => b.order.map((id) => c.tables[id]?.source.name));

/** `name`'s edges, by name. */
async function edgesOf(model: string, name: string) {
   const { c } = await packages.plan({ "m.malloy": model });
   const nameOf = new Map(
      Object.entries(c.tables).map(([id, t]) => [id, t.source.name]),
   );
   const reads = c.builds.flatMap((b) =>
      Object.entries(b.dependsOn)
         .filter(([id]) => nameOf.get(id) === name)
         .flatMap(([, deps]) => deps.map((d) => nameOf.get(d) ?? d)),
   );
   return { c, reads: [...new Set(reads)].sort() };
}

describe("a #(materialize) source's edges to the stored tables its build reads", () => {
   it("names the parent it extends and a #(materialize) source it inlines, whose table it reads", async () => {
      const { c, reads } = await edgesOf(
         `${RAW}${pb()}#(materialize) name="ma" inline=["pb"]
source: ma is pa extend {
  join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
`,
         "ma",
      );
      // pb has its own table, which ma's build reads.
      expect(builtNames(c)).toContain("pb");
      expect(reads).toEqual(["pa", "pb"]);
   });

   it("names none for a stored source it only references", async () => {
      const { c, reads } = await edgesOf(
         `${RAW}${pb()}#(materialize) name="ma"
source: ma is pa extend {
  join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
`,
         "ma",
      );
      expect(builtNames(c)).toContain("pb");
      expect(reads).toEqual(["pa"]);
   });

   it("names a #(materialize) source it inlines, whose table it reads", async () => {
      const { reads } = await edgesOf(
         `${RAW}#(materialize) name="mz"
source: mz is raw2 extend { dimension: e3 is e }
#(materialize) name="ma" inline=["mz"]
source: ma is pa extend {
  join_one: mz on mz.id = id
  dimension: e2 is mz.e
}
`,
         "ma",
      );
      expect(reads).toEqual(["mz", "pa"]);
   });

   it("plans a source extending pa that references pa's twin", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}#(materialize) name="pa2"
source: pa2 is raw -> { group_by: id, c }
#(materialize) name="ma"
source: ma is pa extend { join_one: pa2 on pa2.id = id }
`,
      });
      expect(
         Object.values(derivePackagePlan(c, null).plan!.refusedSources ?? {}),
      ).toEqual([]);
   });
});
