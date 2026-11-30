// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source's edge to each persisted table its build reads
 * (`withMaterializeReadEdges`). Malloy files a `#(materialize)` source over a
 * `#@ persist` source into that source's build target, since it inherits the
 * persist and compiles to the same SQL, and keeps only the dependencies they
 * share, so its own targets drop a persisted source the `#(materialize)`
 * build alone reads through an inlined join. The plan adds that edge, and
 * every consumer of the plan's edges sees it: the wire graph, freshness
 * stamping (`declaredFreshnessIndex`), and the placement refusal. A
 * reference join, read only at query time, and an inlined `#(materialize)`
 * source, whose warehouse SQL the build inlines, add none.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { declaredFreshnessIndex } from "../run/freshness_stamp";
import { derivePackagePlan } from "./build_plan";
import { UPSTREAM_TABLE_UNUSABLE_REASON } from "./downstream_upstreams";

const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""") extend { primary_key: id }
source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""") extend { primary_key: id }
#@ persist name="pa"
source: pa is raw -> { group_by: id, c }
`;

/** `pb`, a persisted source, placed by `placement` (empty for the warehouse). */
const pb = (placement = "") => `#@ persist name="pb"${placement}
source: pb is raw2 -> { group_by: id, e } extend { primary_key: id }
`;

const MA_INLINING_PB = `#(materialize) name="ma" inline=["pb"]
source: ma is pa extend {
  join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
`;

const packages = planPackages();

/** Each planned source's name, by sourceID, and `name`'s edges, by name. */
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

describe("a #(materialize) source's edges to the persisted tables its build reads", () => {
   it("names a persisted source it inlines a join to, beside the one it extends", async () => {
      const { c, reads } = await edgesOf(
         `${RAW}${pb()}${MA_INLINING_PB}`,
         "ma",
      );
      expect(reads).toEqual(["pa", "pb"]);
      // On the wire, and so in freshness stamping: `ma`'s data is no newer
      // than `pb`'s table it was built over.
      const plan = derivePackagePlan(c, null).plan!;
      const address = (n: string) =>
         Object.values(plan.sources).find((s) => s.name === n)!.sourceEntityId;
      expect(
         [...declaredFreshnessIndex(plan).upstreamsOf(address("ma"))].sort(),
      ).toEqual([address("pa"), address("pb")].sort());
   });

   it("names none for a persisted source it only references", async () => {
      const { reads } = await edgesOf(
         `${RAW}${pb()}#(materialize) name="ma"
source: ma is pa extend {
  join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
`,
         "ma",
      );
      expect(reads).toEqual(["pa"]);
   });

   it("names none for a #(materialize) source it inlines, whose warehouse SQL it reads", async () => {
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
      expect(reads).toEqual(["pa"]);
   });

   it("refuses a warehouse #(materialize) source inlining a storage= persisted source, at plan", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}${pb(' storage="lake"')}${MA_INLINING_PB}`,
      });
      const refused = Object.values(
         derivePackagePlan(c, null).plan!.refusedSources ?? {},
      ).filter((r) => r.name === "ma");
      expect(refused).toHaveLength(1);
      expect(refused[0].reason).toBe(UPSTREAM_TABLE_UNUSABLE_REASON);
      expect(refused[0].message).toContain(
         "its upstream 'pb' is stored in the storage= destination 'lake'",
      );
      expect(Object.values(c.tables).map((t) => t.source.name)).not.toContain(
         "ma",
      );
   });
});

/** `pc`, a persisted source the inlined ones are built over. */
const pc = (placement = "") => `#@ persist name="pc"${placement}
source: pc is raw2 -> { group_by: id, e } extend { primary_key: id }
`;

/** `ma` over `pa` with `body`, inlining `inline`. */
const ma = (
   inline: string[],
   body: string,
) => `#(materialize) name="ma" inline=${JSON.stringify(inline)}
source: ma is pa extend {
${body}
}
`;

describe("a #(materialize) source inlining persisted sources built over another", () => {
   // Each joined source is probed with the others found beside it, as a
   // real build's manifest holds them: `pb`'s table is read, not `pc`'s
   // beneath it.
   const SHAPES: { name: string; model: string; reads: string[] }[] = [
      {
         name: "a chain: pb is pc extend {…} -> {…}",
         model: `${RAW}${pc()}#@ persist name="pb"
source: pb is pc extend { dimension: e9 is e } -> { group_by: id, e9 } extend { primary_key: id }
${ma(["pb"], "  join_one: pb on pb.id = id\n  dimension: x is pb.e9")}`,
         reads: ["pa", "pb"],
      },
      {
         name: "a diamond: pb and pb2 both over pc",
         model: `${RAW}${pc()}#@ persist name="pb"
source: pb is pc -> { group_by: id, e } extend { primary_key: id }
#@ persist name="pb2"
source: pb2 is pc -> { group_by: id, f is e } extend { primary_key: id }
${ma(["pb", "pb2"], "  join_one: pb on pb.id = id\n  join_one: pb2 on pb2.id = id\n  dimension: x is pb.e, y is pb2.f")}`,
         reads: ["pa", "pb", "pb2"],
      },
      {
         // `pb2` has no table of its own: it reads `pc`'s, so `pc` stays.
         name: "an extension of pc that only inherits its persist, beside pb over pc",
         model: `${RAW}${pc()}#@ persist name="pb"
source: pb is pc -> { group_by: id, e } extend { primary_key: id }
source: pb2 is pc extend { where: id > 0 }
${ma(["pb", "pb2"], "  join_one: pb on pb.id = id\n  join_one: pb2 on pb2.id = id\n  dimension: x is pb.e, y is pb2.e")}`,
         reads: ["pa", "pb", "pc"],
      },
      {
         name: "an extension of pb over pc that only inherits its persist",
         model: `${RAW}${pc()}#@ persist name="pb"
source: pb is pc -> { group_by: id, e } extend { primary_key: id }
source: pb3 is pb extend { where: id > 0 }
${ma(["pb3"], "  join_one: pb3 on pb3.id = id\n  dimension: x is pb3.e")}`,
         reads: ["pa", "pb"],
      },
   ];
   for (const shape of SHAPES) {
      it(`names only the tables it reads: ${shape.name}`, async () => {
         const { reads } = await edgesOf(shape.model, "ma");
         expect(reads).toEqual(shape.reads);
      });
   }

   it("refuses a warehouse source inlining a storage= chain, naming the table it reads", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}${pc(' storage="lake"')}#@ persist name="pb" storage="lake"
source: pb is pc extend { dimension: e9 is e } -> { group_by: id, e9 } extend { primary_key: id }
${ma(["pb"], "  join_one: pb on pb.id = id\n  dimension: x is pb.e9")}`,
      });
      const refused = Object.values(
         derivePackagePlan(c, null).plan!.refusedSources ?? {},
      ).filter((r) => r.name === "ma");
      expect(refused).toHaveLength(1);
      expect(refused[0].message).toContain("its upstream 'pb'");
   });
});

describe("a #(materialize) source inlining a persisted source with a same-SQL twin", () => {
   // Twins share a compiler key, so the render cannot tell them apart; a run
   // hands a warehouse build the warehouse twin under it, and either
   // same-placement twin's table answers it.
   const twin = (placement: string) => `#@ persist name="pb"
source: pb is raw2 -> { group_by: id, e } extend { primary_key: id }
#@ persist name="pb2"${placement}
source: pb2 is raw2 -> { group_by: id, e } extend { primary_key: id }
${ma(["pb"], "  join_one: pb on pb.id = id\n  join_one: pb2 on pb2.id = id\n  dimension: x is pb.e")}`;

   it("plans a warehouse source over the warehouse twin when it references the storage= one", async () => {
      const { c, reads } = await edgesOf(
         `${RAW}${twin(' storage="lake"')}`,
         "ma",
      );
      expect(reads).toEqual(["pa", "pb"]);
      expect(
         Object.values(derivePackagePlan(c, null).plan!.refusedSources ?? {}),
      ).toEqual([]);
   });

   // A run fills the shared key with whichever reached twin it files last,
   // so the build may read either: both are upstreams.
   it("names every same-placement twin it reaches, inlined or referenced", async () => {
      const { reads } = await edgesOf(`${RAW}${twin("")}`, "ma");
      expect(reads).toEqual(["pa", "pb", "pb2"]);
   });

   it("names every same-placement twin it reaches when it inlines the one under another name", async () => {
      const { reads } = await edgesOf(
         `${RAW}#@ persist name="pb"
source: pb is raw2 -> { group_by: id, e } extend { primary_key: id }
#@ persist name="pb_other"
source: pb2 is raw2 -> { group_by: id, e } extend { primary_key: id }
${ma(["pb2"], "  join_one: pb2 on pb2.id = id\n  join_one: pb on pb.id = id\n  dimension: x is pb2.e")}`,
         "ma",
      );
      expect(reads).toEqual(["pa", "pb", "pb2"]);
   });

   it("plans a source extending pa that references pa's storage= twin", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}#@ persist name="pa2" storage="lake"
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
