// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The load worker's build plan and compilePackageBuildPlan's are one plan:
 * the same sources planned, refused alone and found invalid, in the same
 * order of judgement (a collision before an unbuildable incremental
 * declaration), so a package the load admits is the package a run builds.
 */

import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as path from "path";
import { getPackageLoadPool } from "../../package/load/package_load_pool";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { usePackageLoadPool } from "../../../test_helpers/temp_package";
import { textAddressPackages } from "../../../test_helpers/text_address_packages";
import { hashPackageTreeWithFiles } from "../../versions/package_content_hash";
import { computePackageBuildPlan } from "./build_plan_compile";
import type { PackageAnnotationFinding } from "../../core/annotations/annotation_reader";
import type { PackagePlan } from "../domain/package_plan";

type BuildPlanOutcome = PackagePlan<PackageAnnotationFinding>;

const RAW = `##! experimental { persistence composite_sources }
source: raw is duckdb.sql("""SELECT 1 AS id, DATE '2024-01-01' AS d, 'A' AS c""")
`;

const SHAPES: [string, string][] = [
   [
      "two #(materialize) at one name=, one incremental",
      `${RAW}#(materialize) name="t" refresh="incremental" watermark="d"
source: a is raw extend { where: id > 0 }
#(materialize) name="t"
source: b is raw extend { where: id < 0 }
`,
   ],
   [
      "two #(materialize) at one name=, one incremental",
      `${RAW}#(materialize) name="t" refresh="incremental" watermark="d"
source: a is raw -> { group_by: id, d }
#(materialize) name="t"
source: b is raw -> { group_by: c }
`,
   ],
   [
      "an incremental #(materialize) on DuckDB beside a plain one",
      `${RAW}#(materialize) name="t1" refresh="incremental" watermark="d"
source: a is raw -> { group_by: id, d }
#(materialize) name="t2"
source: b is raw -> { group_by: c }
`,
   ],
   [
      "a #(materialize) with an unknown key",
      `${RAW}#(materialize) nmae="t"
source: a is raw extend { where: id > 0 }
`,
   ],
   [
      "two #(rollup) rollups on two sources",
      `${RAW}source: r is raw extend {
  #(rollup) grain=["c"]
  measure: n is count()
}
source: v is raw extend {
  #(rollup) grain=["c"]
  measure: total is id.sum()
}
`,
   ],
   [
      "a persisted view beside a #(materialize) source",
      `${RAW}#(materialize) name="p"
source: p is raw -> { group_by: c }
source: d is raw extend {
  #(materialize) name="by_c"
  view: by_c is { group_by: c }
}
`,
   ],
   // Shapes with build edges, so the two paths are held to one `dependsOn`
   // and one address for a stacked source, not only for a flat one.
   [
      "a chain of #(materialize) queries, each joining persisted sources",
      `${RAW}source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""")
#(materialize) name="pz"
source: pz is raw2 -> { group_by: id, e }
#(materialize) name="pa"
source: pa is raw -> { group_by: id, c }
#(materialize) name="pq"
source: pq is pa extend { join_one: pz on pz.id = id } -> { group_by: id, e is pz.e }
#(materialize) name="pr"
source: pr is pq extend { join_one: pz on pz.id = id join_one: pa on pa.id = id } -> { group_by: id, c is pa.c, e2 is pz.e }
`,
   ],
   [
      "a #(materialize) chain, a #(rollup) and a persisted view over #(materialize) tables",
      `${RAW}source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""")
#(materialize) name="pa"
source: pa is raw -> { group_by: id, c }
#(materialize) name="pb"
source: pb is raw2 -> { group_by: id, e }
#(materialize) name="ma"
source: ma is pa extend { where: id > 0 }
#(materialize) name="mb"
source: mb is ma extend { where: id > 1 }
source: r is pb extend {
  join_one: pa on pa.id = id
  #(rollup) grain=["e"]
  measure: n is count()
  #(materialize) name="vv"
  view: by_c is { group_by: pa.c, aggregate: n2 is count() }
}
`,
   ],
   [
      "two gated #(materialize) sources",
      `${RAW.replace("composite_sources", "composite_sources givens")}given:
  ORG :: number

#(access_filter) id = $ORG
#(materialize) name="gp"
source: gp is raw -> { select: id, c } extend {}
#(access_filter) id = $ORG
#(materialize) name="gm"
source: gm is raw extend { where: id > 0 }
`,
   ],
];

/**
 * Everything a derived plan carries, as plain sorted data, so the two paths
 * are compared field by field.
 */
function whole(outcome: BuildPlanOutcome) {
   const sorted = <T>(values: Iterable<T>) => [...values].sort();
   return {
      ...outcome,
      annotationFindings: sorted(
         outcome.annotationFindings.map((f) => JSON.stringify(f)),
      ),
      databaseSourceEligibility: {
         ...outcome.databaseSourceEligibility,
         eligibleEntityIds: sorted(
            outcome.databaseSourceEligibility.eligibleEntityIds,
         ),
      },
   };
}

/** What both paths must agree on, order-free. */
function judged(outcome: BuildPlanOutcome) {
   const sorted = (values: Iterable<string>) => [...values].sort();
   return {
      planned: Object.values(outcome.plan?.sources ?? {})
         .map((s) => s.name)
         .sort(),
      refused: Object.values(outcome.plan?.refusedSources ?? {})
         .map((r) => `${r.name}:${r.tier}:${r.reason}`)
         .sort(),
      findings: outcome.annotationFindings
         .map((f) => `${f.outcome}:${f.code}:${f.subject ?? ""}`)
         .sort(),
      databaseSourceEligibility: {
         eligible: sorted(outcome.databaseSourceEligibility.eligibleEntityIds),
         refused: sorted(
            Object.keys(outcome.databaseSourceEligibility.refused),
         ),
      },
      compilerKeys: Object.entries(outcome.compilerKeys).sort(),
   };
}

/** Both paths' outcomes for `model`, `publisher.json` holding `manifest`. */
async function bothPaths(
   packages: ReturnType<typeof tempBuildPlanPackages>,
   model: string,
   manifest: Record<string, unknown> = {},
   published?: { versionId: string; scope: string },
) {
   const pkg = await packages.create(
      model,
      published
         ? {
              getPackageMetadata: () => ({ scope: published.scope }),
              getVersionId: () => published.versionId,
           }
         : {},
   );
   await fs.writeFile(
      path.join(pkg.getPackagePath(), "publisher.json"),
      JSON.stringify({ name: "pkg", description: "fixture", ...manifest }),
   );
   const main = await computePackageBuildPlan(pkg);
   const loaded = await getPackageLoadPool().loadPackage({
      packagePath: pkg.getPackagePath(),
      packageName: "pkg",
      // The package the main path's port names, so its text addresses
      // are the same tables'.
      environmentName: "env",
      malloyConfig: pkg.getMalloyConfig(),
      defaultConnectionName: "duckdb",
      computeBuildPlan: true,
      ...(published
         ? {
              publishedVersion: true,
              version: { versionId: published.versionId },
           }
         : {}),
   });
   return { main, worker: loaded.buildPlan };
}

describe("the load worker and compilePackageBuildPlan plan alike", () => {
   usePackageLoadPool();
   const packages = tempBuildPlanPackages();
   afterAll(() => packages.cleanup());

   for (const [name, model] of SHAPES) {
      it(name, async () => {
         const { main, worker } = await bothPaths(packages, model);
         expect(worker?.ok).toBe(true);
         if (!worker?.ok) return;
         expect(judged(worker.packagePlan)).toEqual(judged(main));
         // Every side table, not only the judgement.
         expect(whole(worker.packagePlan)).toEqual(whole(main));
      });
   }

   // A `.sql()` read on the sandbox folds every file of the version, by
   // content: no catalog read, so only the manifest can tell the paths apart.
   it("a published version's kept file manifest folds into both paths' text addresses alike", async () => {
      const textPackages = textAddressPackages();
      try {
         const pkg = await textPackages.create(
            {
               "m.malloy": `##! experimental { persistence }
#(materialize)
source: s is duckdb.sql("SELECT * FROM 'd.csv'") -> { group_by: a }
`,
               "d.csv": "a\n1\n",
               "publisher.json": JSON.stringify({ name: "pkg" }),
            },
            "1.0.0",
            true,
         );
         const files = (await hashPackageTreeWithFiles(pkg.getPackagePath()))
            .files;
         const main = await computePackageBuildPlan(pkg);
         const loaded = await getPackageLoadPool().loadPackage({
            packagePath: pkg.getPackagePath(),
            packageName: "pkg",
            environmentName: "env",
            malloyConfig: pkg.getMalloyConfig(),
            defaultConnectionName: "duckdb",
            computeBuildPlan: true,
            publishedVersion: true,
            version: { versionId: "1.0.0", files },
         });
         const worker = loaded.buildPlan;
         expect(worker?.ok).toBe(true);
         if (!worker?.ok) return;
         expect(Object.keys(main.plan?.sources ?? {})).toHaveLength(1);
         expect(judged(worker.packagePlan)).toEqual(judged(main));
         // Without the manifest the worker folds the version's id instead:
         // another address, so the manifest is what made them agree.
         const unkept = await getPackageLoadPool().loadPackage({
            packagePath: pkg.getPackagePath(),
            packageName: "pkg",
            environmentName: "env",
            malloyConfig: pkg.getMalloyConfig(),
            defaultConnectionName: "duckdb",
            computeBuildPlan: true,
            publishedVersion: true,
            version: { versionId: "1.0.0" },
         });
         expect(unkept.buildPlan?.ok).toBe(true);
         if (!unkept.buildPlan?.ok) return;
         expect(judged(unkept.buildPlan.packagePlan)).not.toEqual(judged(main));
      } finally {
         await textPackages.cleanup();
      }
   });

   it("sends a plan that survives structured cloning unchanged", async () => {
      const { worker } = await bothPaths(packages, SHAPES[4][1]);
      expect(worker?.ok).toBe(true);
      if (!worker?.ok) return;
      expect(structuredClone(worker.packagePlan)).toEqual(worker.packagePlan);
   });

   it("a published version of a scope: version package", async () => {
      // Two `name=` the same: each a readable name of its own per version,
      // so no collision on either path.
      const { main, worker } = await bothPaths(
         packages,
         SHAPES[1][1],
         { materialization: { scope: "version" } },
         { versionId: "1.0.0", scope: "version" },
      );
      expect(worker?.ok).toBe(true);
      if (!worker?.ok) return;
      expect(judged(worker.packagePlan)).toEqual(judged(main));
      expect(
         main.annotationFindings.filter(
            (f) => f.code === "materialization-table-collision",
         ),
      ).toEqual([]);
   });

   it("refuses a name= the readable name would rewrite in a version of a scope: version package, on both paths", async () => {
      const model = `${RAW}#(materialize) name="analytics.My-Table"
source: a is raw -> { group_by: c }
#(materialize) name="2024_t"
source: b is raw extend { where: id > 0 }
#(materialize) name="Plain_T"
source: c is raw -> { group_by: id }
source: d is raw extend {
  #(materialize) name="by__c"
  view: by_c is { group_by: c }
}
`;
      const published = { versionId: "1.0.0", scope: "version" };
      const manifest = { materialization: { scope: "version" } };
      const { main, worker } = await bothPaths(
         packages,
         model,
         manifest,
         published,
      );
      expect(worker?.ok).toBe(true);
      if (!worker?.ok) return;
      expect(judged(worker.packagePlan)).toEqual(judged(main));
      // Each fails the load under its route's code; a name= lowercasing
      // alone changes (`Plain_T`) is planned.
      expect(
         main.annotationFindings
            .filter((f) => f.outcome === "malformed")
            .map((f) => [f.code, f.subject])
            .sort(),
      ).toEqual([
         ["materialize-bad-value", "a"],
         ["materialize-bad-value", "b"],
         ["materialize-bad-value", "d -> by_c"],
      ]);
      const [a] = main.annotationFindings.filter(
         (f) => f.subject === "a" && f.outcome === "malformed",
      );
      expect(a.message).toContain('would write "My-Table" as "my_table"');
      expect(
         Object.values(main.plan?.sources ?? {}).map((s) => s.name),
      ).toEqual(["c"]);
      // Outside a version, a name= is the table's exact name: not refused.
      const unversioned = await bothPaths(packages, model, manifest);
      expect(
         unversioned.main.annotationFindings.filter(
            (f) => f.outcome === "malformed",
         ),
      ).toEqual([]);
   });

   it("refuses a pair table's name= the readable name would rewrite, and an unusable name= once", async () => {
      const model = `${RAW}source: lines is duckdb.sql("""SELECT 7 AS line_id, 1 AS order_id, 5 AS qty""") extend {
  primary_key: line_id
}
#(materialize) name="My-Pair" inline=["lines"]
source: orders is raw extend {
  primary_key: id
  join_many: lines on lines.order_id = id
}
#(materialize) name='analytics."Orders"'
source: q is raw -> { group_by: c }
`;
      const { main, worker } = await bothPaths(
         packages,
         model,
         { materialization: { scope: "version" } },
         { versionId: "1.0.0", scope: "version" },
      );
      expect(worker?.ok).toBe(true);
      if (!worker?.ok) return;
      expect(judged(worker.packagePlan)).toEqual(judged(main));
      const malformed = main.annotationFindings
         .filter((f) => f.outcome === "malformed")
         .map((f) => [f.code, f.subject]);
      // `#(materialize)` on q is `#(materialize)`'s synonym: its unusable name=
      // is that route's finding, once.
      expect(malformed.sort()).toEqual([
         ["materialize-bad-value", "orders"],
         ["materialize-bad-value", "q"],
      ]);
      // Neither is planned; the load fails on their findings.
      expect(Object.values(main.plan?.sources ?? {})).toEqual([]);
   });

   it("judges a collision before an unbuildable incremental declaration", async () => {
      const pkg = await packages.create(SHAPES[0][1]);
      const main = await computePackageBuildPlan(pkg);
      expect(
         main.annotationFindings.filter(
            (f) => f.code === "materialization-table-collision",
         ),
      ).toHaveLength(2);
   });
});
