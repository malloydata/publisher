// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a plan leaves out and must not be answered live is held, whatever the reason it
// was left out for (docs/freshness.md, 2.1).
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import {
   type Omission,
   OMITTED_SOURCE_REASONS,
   type OmittedSourceReason,
   UPSTREAM_CHECK_INCOMPLETE,
} from "../domain/omitted_sources";
import { derivePackagePlan } from "./build_plan";
import { compilePackageBuildPlan } from "./build_plan_compile";

const keys = (fallback: string) =>
   `freshness.window=1h freshness.fallback=${fallback}`;
const MODEL = `source: raw is duckdb.table("raw") extend { measure: n is count() }
#(materialize) ${keys("refuse")}
source: s is raw extend { where: id > 1 }
#(materialize) freshness.window=1h
source: silent is raw extend { where: id > 2 }
#(materialize) ${keys("live")}
source: b is raw extend {
   where: id > 3
   measure: cnt is count()
   #(materialize) ${keys("refuse")}
   view: v is { group_by: id; aggregate: cnt }
   #(materialize) ${keys("live")}
   view: w is { group_by: category; aggregate: cnt }
   #(rollup) grain=[category]
   measure: silent_total is id.sum()
}
source: unstored is raw extend {
   where: id > 4
   #(rollup) grain=[category] ${keys("refuse")}
   measure: total is id.sum()
}
source: asked_of is raw extend { where: id > 5 }
#(materialize) ${keys("refuse")}
query: q is asked_of -> { group_by: id }
`;

const IMPORTER = `import "m.malloy"
source: own is asked_of extend {
   measure: cnt is count()
   #(materialize) ${keys("live")}
   view: u is { group_by: id; aggregate: cnt }
}
source: far is s -> { group_by: id }
`;

const packages = tempBuildPlanPackages();
let compiled: Awaited<ReturnType<typeof compilePackageBuildPlan>>;
beforeAll(async () => {
   const pkg = await packages.create({
      "m.malloy": MODEL,
      "n.malloy": IMPORTER,
   });
   const duckdb = await pkg.getMalloyConnection("duckdb");
   await duckdb.runSQL("CREATE TABLE raw AS SELECT 1 AS id, 'a' AS category");
   compiled = await compilePackageBuildPlan(pkg);
});
afterAll(() => packages.cleanup());

const nameOf = (sourceID: string) => sourceID.split("@")[0]!;

/** The plan once it has lost what is named so, or every table of the file, for `reason`. */
function planWithout(
   lost: string | { fileOf: string },
   reason: OmittedSourceReason,
   packageFallback?: "refuse",
) {
   const isFile = typeof lost !== "string";
   const [sourceID] = Object.keys(compiled.tables).filter((id) =>
      nameOf(id).startsWith(isFile ? lost.fileOf : lost),
   );
   const file = sourceID!.slice(sourceID!.indexOf("@") + 1);
   const isLost = (id: string) =>
      isFile ? id.endsWith(`@${file}`) : id === sourceID;
   const omission: Omission = isFile
      ? { file, reason }
      : { sourceID: sourceID!, reason };
   return derivePackagePlan(
      {
         ...compiled,
         tables: Object.fromEntries(
            Object.entries(compiled.tables).filter(([id]) => !isLost(id)),
         ),
         refusedTables: Object.fromEntries(
            Object.entries(compiled.tables).filter(
               ([id]) => !isFile && isLost(id),
            ),
         ),
         builds: compiled.builds.map((build) => ({
            ...build,
            order: build.order.filter((id) => !isLost(id)),
         })),
         omittedSources: [omission],
      },
      packageFallback
         ? { freshness: { window: "1h", fallback: packageFallback } }
         : null,
   );
}

/** What is held then. */
const heldWithout = (...lost: Parameters<typeof planWithout>) =>
   planWithout(...lost).unplanned?.refusing.map(({ name }) => name);

describe("what a plan leaves out", () => {
   it("is all planned here at first, and nothing is held", () => {
      expect(Object.keys(compiled.tables).map(nameOf).sort()).toEqual([
         "b",
         expect.stringMatching(/^b__rollup__/),
         "b__v__view",
         "b__w__view",
         "own__u__view",
         "q__query",
         "s",
         "silent",
         expect.stringMatching(/^unstored__rollup__/),
      ]);
      expect(derivePackagePlan(compiled, null).unplanned).toBeUndefined();
   });

   for (const reason of OMITTED_SOURCE_REASONS) {
      it(`is held where it declares refuse, left out as ${reason}`, () => {
         expect(heldWithout("s", reason)).toEqual(["s"]);
         expect(heldWithout("silent", reason)).toEqual([]);
         expect(heldWithout("silent", reason, "refuse")).toEqual(["silent"]);
         expect(heldWithout({ fileOf: "s" }, reason)).toEqual(["s"]);
         // A view or a stored query over a source that may be answered live.
         expect(heldWithout("b__v", reason)).toEqual(["b"]);
         expect(heldWithout("b__w", reason)).toEqual([]);
         expect(heldWithout("q__query", reason)).toEqual(["asked_of"]);
         expect(heldWithout({ fileOf: "b__v" }, reason)).toEqual([
            "asked_of",
            "b",
         ]);
         // A rollup leaves its queries to a source that the plan has.
         expect(heldWithout("b__rollup", reason, "refuse")).toEqual([]);
         expect(heldWithout("unstored__rollup", reason)).toEqual(["unstored"]);
      });
   }

   it("keeps what another file writes over it, which it holds too", () => {
      const { sourceBases } = planWithout({ fileOf: "s" }, "model_refused");
      expect(
         Object.entries(sourceBases).map(([sourceID, steps]) => [
            nameOf(sourceID),
            steps.map(({ base }) => nameOf(base)),
         ]),
      ).toContainEqual(["far", ["s"]]);
   });

   it("says what a source is held for, where it does not refuse itself", () => {
      const { unplanned } = derivePackagePlan(
         {
            ...compiled,
            tables: {},
            builds: [],
            omittedSources: Object.keys(compiled.tables).map((sourceID) => ({
               sourceID,
               reason: "unkeyable",
            })),
         },
         null,
      );
      expect(
         unplanned?.refusing.map((one) => [
            one.name,
            "heldFor" in one ? one.heldFor : undefined,
         ]),
      ).toEqual([
         ["asked_of", ["q"]],
         ["b", ["v"]],
         ["s", undefined],
         ["unstored", ["total"]],
      ]);
   });

   it("holds nothing that the file only imports", () => {
      expect(
         heldWithout({ fileOf: "own__u" }, "persisted_view_companion_failed"),
      ).toEqual([]);
   });

   it("names the file, and says where the check is done again", () => {
      for (const reason of OMITTED_SOURCE_REASONS) {
         const [sourceID] = Object.keys(compiled.tables);
         const { unplanned } = derivePackagePlan(
            {
               ...compiled,
               tables: {},
               builds: [],
               omittedSources: [{ sourceID: sourceID!, reason }],
            },
            null,
         );
         expect(unplanned?.files).toHaveLength(1);
         expect(unplanned?.readAgain).toEqual(
            reason === UPSTREAM_CHECK_INCOMPLETE ? unplanned!.files : undefined,
         );
      }
   });
});
