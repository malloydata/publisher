// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Issue #2965: a model file whose planning throws outside its contained legs
// costs its own sources, not the package's plan, unless keeping the rest
// could answer wrongly. Planned on the main thread, through the one function
// the load worker collects each file with too.

import { afterEach, describe, expect, it, mock, spyOn } from "bun:test";
import { pathToFileURL } from "url";
import * as path from "path";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { BuildCancelledError } from "../domain/build_cancelled";
import { EVERY_SOURCE } from "../domain/compiled_build_plan";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import * as accessClosure from "./access_closure";
import { derivePackagePlan } from "./build_plan";
import {
   compilePackageBuildPlan,
   computeLoadPlan,
   runLoadGateText,
} from "./build_plan_compile";
import * as persistPlan from "./persist_plan";

const packages = tempBuildPlanPackages();
afterEach(async () => {
   mock.restore();
   await packages.cleanup();
});

const stored = (name: string, from = `duckdb.sql("SELECT 1 AS k")`) =>
   `#(materialize)\nsource: ${name} is ${from} -> { group_by: k }\n`;

/** Planning `modelPath` throws `error` after its legs, as an uncontained step does. */
function failPlanningOf(modelPath: string, error: Error = new Error("boom")) {
   const real = persistPlan.persistLineFindings;
   spyOn(persistPlan, "persistLineFindings").mockImplementation(
      (...args: Parameters<typeof real>) => {
         if (args[2] === modelPath) throw error;
         return real(...args);
      },
   );
}

async function load(
   files: Record<string, string>,
   overrides: Parameters<typeof packages.create>[1] = {},
) {
   const pkg = await packages.create(files, overrides);
   const diagnostics: PlanDiagnostic[] = [];
   const { packagePlan } = await computeLoadPlan(pkg, undefined, diagnostics);
   const { plan } = packagePlan;
   const names = (records: object | undefined) =>
      Object.values(records ?? {})
         .map((s: { name: string }) => s.name)
         .sort();
   return {
      pkg,
      packagePlan,
      diagnostics,
      planned: names(plan?.sources),
      refused: Object.values(plan?.refusedSources ?? {}).map((r) => [
         r.name,
         r.reason,
      ]),
      omitted: (plan?.omittedFiles ?? []).map((o) => [
         path.basename(new URL(o.file).pathname),
         o.reason,
      ]),
   };
}

const omittedAs = (file: string, reason: string) =>
   ["", ".persist-view.malloy", ".preaggregate.malloy"].map((suffix) => [
      `${file}${suffix}`,
      reason,
   ]);

describe("a model file whose planning fails", () => {
   it("costs its own sources, names itself, and keeps the other files' plan", async () => {
      failPlanningOf("bad.malloy");
      const out = await load({
         "bad.malloy": stored("lost"),
         "good.malloy": stored("kept"),
      });
      expect(out.planned).toEqual(["kept"]);
      expect(out.omitted).toEqual(omittedAs("bad.malloy", "model_plan_failed"));
      expect(out.packagePlan.failedModels).toEqual([
         { modelPath: "bad.malloy", message: "boom" },
      ]);
      expect(
         out.diagnostics.filter((d) => d.code === "model_plan_failed"),
      ).toEqual([
         expect.objectContaining({
            level: "error",
            fields: { modelPath: "bad.malloy", code: expect.any(String) },
         }),
      ]);
   });

   it("costs a run's plan the same sources", async () => {
      failPlanningOf("bad.malloy");
      const pkg = await packages.create({
         "bad.malloy": stored("lost"),
         "good.malloy": stored("kept"),
      });
      const { plan } = derivePackagePlan(
         await compilePackageBuildPlan(pkg),
         null,
      );
      expect(Object.values(plan!.sources).map((s) => s.name)).toEqual(["kept"]);
      expect(plan!.omittedFiles).toHaveLength(3);
   });

   it("refuses a source in another file built over one of its, never building it from raw", async () => {
      failPlanningOf("bad.malloy");
      const files = {
         "bad.malloy": stored("lost"),
         "down.malloy": `import "bad.malloy"\n${stored("down", "lost")}#(materialize)\nsource: wider is lost extend { dimension: d is k + 1 }\n`,
         "good.malloy": stored("kept"),
      };
      for (const order of [
         files,
         Object.fromEntries(Object.entries(files).reverse()),
      ]) {
         const out = await load(order);
         expect(out.planned).toEqual(["kept"]);
         expect(out.refused.sort()).toEqual([
            ["down", "upstream_table_unusable"],
            ["wider", "upstream_table_unusable"],
         ]);
      }
   });

   it("fails the whole plan, naming the file, when it imports a file that plans a table", async () => {
      // `shown` is served through `kept`'s table; whether the freshness it
      // declares allows that was not checked.
      failPlanningOf("bad.malloy");
      const direct = {
         "bad.malloy": `import "good.malloy"\nsource: shown is kept extend { dimension: d is k }\n`,
         "good.malloy": stored("kept"),
      };
      const nested = {
         "bad.malloy": 'import "between.malloy"\n',
         "between.malloy": 'import "good.malloy"\n',
         "good.malloy": stored("kept"),
      };
      for (const files of [direct, nested]) {
         const pkg = await packages.create(files);
         const found: PlanDiagnostic[] = [];
         await expect(computeLoadPlan(pkg, undefined, found)).rejects.toThrow(
            "bad.malloy: boom",
         );
         expect(
            found.find((d) => d.code === "plan_failed_on_model")?.fields,
         ).toEqual({ modelPath: "bad.malloy" });
      }
   });

   it("keeps the rest when what it imports plans no table", async () => {
      failPlanningOf("bad.malloy");
      const out = await load({
         "bad.malloy": `import "plain.malloy"\n${stored("lost", "p")}`,
         "good.malloy": stored("kept"),
         "plain.malloy": 'source: p is duckdb.sql("SELECT 1 AS k")\n',
      });
      expect(out.planned).toEqual(["kept"]);
   });

   it("still says what its access decisions read, and every source when that cannot be told", async () => {
      const files = {
         "bad.malloy": `##! experimental.givens
given: G :: string is 'a'
source: grants is duckdb.sql("SELECT 1 AS k, 'a' AS who")
#(access_filter) "g.who = $G"
source: gated is duckdb.sql("SELECT 1 AS k") extend {
   join_one: g is grants on k = g.k
}
`,
         "good.malloy": stored("kept"),
      };
      const whole = (await load(files)).packagePlan.accessReads;
      expect(whole!.some((id) => id.startsWith("grants@"))).toBe(true);
      failPlanningOf("bad.malloy");
      const names = (ids: readonly string[] | undefined) =>
         (ids ?? []).map((id) => id.split("@")[0]);
      expect(names((await load(files)).packagePlan.accessReads)).toEqual(
         names(whole),
      );
      const real = accessClosure.collectAccessReads;
      spyOn(accessClosure, "collectAccessReads").mockImplementation(
         (...args: Parameters<typeof real>) => {
            if ("gated" in (args[0] as object)) throw new Error("unreadable");
            return real(...args);
         },
      );
      const out = await load(files);
      expect(out.packagePlan.accessReads).toContain(EVERY_SOURCE);
      expect(out.planned).toEqual(["kept"]);
   });

   it("still fails the load on an invalid annotation it carries", async () => {
      failPlanningOf("bad.malloy");
      const { packagePlan } = await load({
         "bad.malloy": `#(materialise)\nsource: typo is duckdb.sql("SELECT 1 AS k")\n`,
         "good.malloy": stored("kept"),
      });
      expect(runLoadGateText(packagePlan, { versionScoped: false })).toContain(
         "materialization-near-miss",
      );
   });

   it("withholds a DuckDB crash's text", async () => {
      failPlanningOf(
         "bad.malloy",
         new Error("INTERNAL Error: value 'secret' at /srv/x"),
      );
      const { packagePlan } = await load({
         "bad.malloy": stored("lost"),
         "good.malloy": stored("kept"),
      });
      expect(packagePlan.failedModels![0].message).not.toContain("secret");
   });

   it("does not contain a cancelled build", async () => {
      failPlanningOf("bad.malloy", new BuildCancelledError());
      const pkg = await packages.create({
         "bad.malloy": stored("lost"),
         "good.malloy": stored("kept"),
      });
      await expect(compilePackageBuildPlan(pkg)).rejects.toBeInstanceOf(
         BuildCancelledError,
      );
   });
});

describe("a model file that does not compile", () => {
   const files = {
      "broken.malloy": "source: nope is duckdb.sql(",
      "good.malloy": stored("kept"),
   };

   it("fails the whole plan, naming the file, unless the package refused it", async () => {
      const pkg = await packages.create(files);
      const found: PlanDiagnostic[] = [];
      await expect(computeLoadPlan(pkg, undefined, found)).rejects.toThrow();
      expect(
         found.find((d) => d.code === "plan_failed_on_model")?.fields,
      ).toEqual({ modelPath: "broken.malloy" });
   });

   it("is left out, and the rest kept, when the package refused it", async () => {
      const out = await load(files, {
         refusedModelPaths: () => new Set(["broken.malloy"]),
      });
      expect(out.planned).toEqual(["kept"]);
      expect(out.omitted).toEqual(omittedAs("broken.malloy", "model_refused"));
      expect(out.packagePlan.failedModels).toBeUndefined();
      // The file's URL is the one its sourceIDs would carry.
      expect(out.packagePlan.plan!.omittedFiles!.map((o) => o.file)).toContain(
         pathToFileURL(path.join(out.pkg.getPackagePath(), "broken.malloy"))
            .href,
      );
   });
});
