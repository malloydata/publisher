// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A refused `#@ persist` source joins its address's name fold
 * (`addFoldSiblings` in build_plan.ts), read off Malloy's own walk of the
 * author's model. When that walk throws, the refused sources are left out of
 * the fold, so a sibling that shares a build with one may move address: the
 * plan says so with a `fold_siblings_unplanned` warning, never silently.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { installSettings } from "../../../test_helpers/settings_env";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import {
   collectModelBuildPlan,
   emptyBuildPlanParts,
   finishBuildPlan,
} from "./build_plan";
import { collectPlanDiagnostics } from "./plan_diagnostics";

const dirs: string[] = [];
const connections: DuckDBConnection[] = [];
afterAll(async () => {
   for (const c of connections) await c.close().catch(() => {});
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

const MODEL = `##! experimental { persistence givens }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
given: G :: number is 1
#@ persist name="p1"
source: p is (raw -> { select: a, b }) extend { where: a = $G }
#@ persist name="p2"
source: q is p extend { dimension: c is a + 1 }
`;

/** A refused explicit `#(materialize)` source and no `#@ persist` at all. */
const MATERIALIZE_ONLY = `##! experimental { persistence givens }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
given: G :: number is 1
source: p is (raw -> { select: a, b }) extend { where: a = $G }
#(materialize) name="m2"
source: q is p extend { dimension: c is a + 1 }
`;

/** The finding the walk's failure leaves, and the plan's folds, for `model`. */
async function planWith(walkFails: boolean, model = MODEL) {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "fold-siblings-"));
   dirs.push(dir);
   fs.writeFileSync(path.join(dir, "m.malloy"), model);
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   connections.push(duckdb);
   const conns = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   const base = pathToFileURL(dir + "/");
   const urlReader: URLReader = {
      readURL: async (url: URL) => fs.readFileSync(url, "utf8"),
   };
   const reader = (overlay: ReadonlyMap<string, string>): URLReader => ({
      readURL: async (url: URL) =>
         overlay.get(url.href) ?? fs.readFileSync(url, "utf8"),
   });
   const author = new Runtime({ urlReader, connections: conns });
   // The author's runtime, whose walk of its own model throws.
   const runtime = walkFails
      ? new Proxy(author, {
           get: (target, key) =>
              key === "getBuildTargets"
                 ? async () => {
                      throw Object.assign(new Error("walk failed"), {
                         code: "walk_unavailable",
                      });
                   }
                 : Reflect.get(target, key, target),
        })
      : author;
   const { restore } = installSettings({ env: {} });
   try {
      const materializer = author.loadModel(new URL("m.malloy", base), {
         importBaseURL: base,
      });
      const malloyModel = await materializer.getModel();
      const parts = emptyBuildPlanParts();
      const diagnostics: PlanDiagnostic[] = [];
      await collectPlanDiagnostics(diagnostics, () =>
         collectModelBuildPlan(parts, {
            modelPath: "m.malloy",
            packagePath: dir,
            materializer,
            malloyModel,
            runtime,
            getRuntime: async (overlay) => ({
               runtime: new Runtime({
                  urlReader: reader(overlay),
                  connections: conns,
               }),
               importBaseURL: base,
            }),
         }),
      );
      const plan = finishBuildPlan(parts, {
         connectionDigests: { duckdb: "digest" },
         connections: new Map(),
         versionScoped: false,
         keepIncrementalUnbuildable: true,
      });
      return {
         findings: diagnostics.filter(
            (d) => d.code === "fold_siblings_unplanned",
         ),
         folded: Object.keys(plan.tableFolds).map((id) => id.split("@")[0]),
      };
   } finally {
      restore();
   }
}

describe("a refused #@ persist source the walk cannot plan", () => {
   it("warns fold_siblings_unplanned, naming the model, the refused sources and the error's code", async () => {
      const { findings, folded } = await planWith(true);
      expect(findings).toHaveLength(1);
      expect(findings[0]).toMatchObject({
         code: "fold_siblings_unplanned",
         level: "warn",
         fields: {
            modelPath: "m.malloy",
            sources: ["q"],
            code: "walk_unavailable",
         },
      });
      // Left out of the fold, so p keeps the plain address (a move the
      // warning says).
      expect(folded).toEqual([]);
   });

   it("says nothing when the walk plans, and folds p with its refused sibling", async () => {
      const { findings, folded } = await planWith(false);
      expect(findings).toEqual([]);
      expect(folded).toEqual(["p"]);
   });
});

describe("a refused explicit #(materialize) source and a walk that throws", () => {
   it("warns nothing: no #@ persist source is in a name fold", async () => {
      const { findings } = await planWith(true, MATERIALIZE_ONLY);
      expect(findings).toEqual([]);
   });
});
