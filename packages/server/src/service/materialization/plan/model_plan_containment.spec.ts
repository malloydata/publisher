// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Issue #2965: a model file that compiles but cannot be planned fails the whole
// plan, naming it, since other files' tables may depend on what was not read
// from it; a file a published version refused is left out, and the rest kept.

import { afterEach, describe, expect, it, mock, spyOn } from "bun:test";
import { pathToFileURL } from "url";
import * as path from "path";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { BuildCancelledError } from "../domain/build_cancelled";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import * as accessClosure from "./access_closure";
import { compilePackageBuildPlan, computeLoadPlan } from "./build_plan_compile";
import * as persistPlan from "./persist_plan";
import { collectPlanDiagnostics } from "./plan_diagnostics";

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

/** Planning a file that declares `marker` throws before any of its parts is read. */
function failBeforePartsOf(marker: string) {
   const real = accessClosure.collectAccessReads;
   spyOn(accessClosure, "collectAccessReads").mockImplementation(
      (...args: Parameters<typeof real>) => {
         if (marker in (args[0] as object)) throw new Error("boom");
         return real(...args);
      },
   );
}

/** The whole plan of `files`, a load's and a run's, fails naming `bad.malloy`. */
async function expectWholePlanFails(files: Record<string, string>) {
   const pkg = await packages.create(files);
   const plans: ((found: PlanDiagnostic[]) => Promise<unknown>)[] = [
      (found) => computeLoadPlan(pkg, undefined, found),
      (found) =>
         collectPlanDiagnostics(found, () => compilePackageBuildPlan(pkg)),
   ];
   for (const plan of plans) {
      const found: PlanDiagnostic[] = [];
      await expect(plan(found)).rejects.toThrow("boom");
      expect(
         found
            .filter((d) => d.code === "plan_failed_on_model")
            .map((d) => [d.level, d.fields]),
      ).toEqual([["error", { modelPath: "bad.malloy" }]]);
   }
}

const MARKER = 'source: marker is duckdb.sql("SELECT 1 AS k")\n';

describe("a model file that compiles but cannot be planned", () => {
   it("fails the whole plan, naming the file, wherever its planning throws", async () => {
      const files = {
         "bad.malloy": MARKER + stored("lost"),
         "good.malloy": stored("kept"),
      };
      failPlanningOf("bad.malloy");
      await expectWholePlanFails(files);
      mock.restore();
      failBeforePartsOf("marker");
      await expectWholePlanFails(files);
   });

   // Its stored source would be planned with nothing tying it to `lost`.
   it("fails it when another file's stored source joins one of its, directly or through a third file", async () => {
      const bad = MARKER + stored("lost");
      const direct = {
         "bad.malloy": bad,
         "down.malloy": `import { lost } from "bad.malloy"
#(materialize)
source: down is duckdb.sql("SELECT 1 AS k") extend { join_one: lost on lost.k = k } -> { group_by: k, lk is lost.k }
`,
      };
      const nested = {
         "bad.malloy": bad,
         "mid.malloy": `import { lost } from "bad.malloy"
source: via is duckdb.sql("SELECT 1 AS k") extend { join_one: lost on lost.k = k }
`,
         "down.malloy": `import { via } from "mid.malloy"
#(materialize)
source: down is via -> { group_by: k, lk is lost.k }
`,
      };
      expect((await load(direct)).planned).toEqual(["down", "lost"]);
      expect((await load(nested)).planned).toEqual(["down", "lost"]);
      failBeforePartsOf("marker");
      await expectWholePlanFails(direct);
      await expectWholePlanFails(nested);
   });

   // The load refuses each on its own; the plan cannot say so of the rest.
   it("fails it when the file holds a `#@ persist` line, or a table name another file writes", async () => {
      const persist = {
         "bad.malloy": `${MARKER}#@ persist name="p"\nsource: p is duckdb.sql("SELECT 1 AS k") -> { group_by: k }\n`,
         "good.malloy": stored("kept"),
      };
      const named = (name: string, value: number) =>
         stored(name, `duckdb.sql("SELECT ${value} AS k")`).replace(
            "#(materialize)",
            '#(materialize) name="same"',
         );
      const sameName = {
         "bad.malloy": MARKER + named("lost", 1),
         "good.malloy": named("kept", 2),
      };
      const codes = async (files: Record<string, string>) =>
         (await load(files)).packagePlan.annotationFindings.map((f) => f.code);
      expect(await codes(persist)).toEqual(["persist-retired"]);
      expect(await codes(sameName)).toEqual([
         "materialization-table-collision",
         "materialization-table-collision",
      ]);
      failBeforePartsOf("marker");
      await expectWholePlanFails(persist);
      await expectWholePlanFails(sameName);
   });

   it("names no file for a cancelled build", async () => {
      failPlanningOf("bad.malloy", new BuildCancelledError());
      const pkg = await packages.create({
         "bad.malloy": stored("lost"),
         "good.malloy": stored("kept"),
      });
      const found: PlanDiagnostic[] = [];
      await expect(
         computeLoadPlan(pkg, undefined, found),
      ).rejects.toBeInstanceOf(BuildCancelledError);
      expect(found).toEqual([]);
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
      expect(out.omitted).toEqual(
         ["", ".persist-view.malloy", ".preaggregate.malloy"].map((suffix) => [
            `broken.malloy${suffix}`,
            "model_refused",
         ]),
      );
      // The file's URL is the one its sourceIDs would carry.
      expect(out.packagePlan.plan!.omittedFiles!.map((o) => o.file)).toContain(
         pathToFileURL(path.join(out.pkg.getPackagePath(), "broken.malloy"))
            .href,
      );
   });
});
