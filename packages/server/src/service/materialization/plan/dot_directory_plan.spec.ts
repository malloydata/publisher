// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A file under a dot-directory of the package is in no model list
 * (`listPackageTree`), so the stored sources a model reaches in it are
 * planned from that model: only those it reaches, with the parents they
 * build over, never the whole file. Each case is planned both ways a package
 * is: per-model parts merged in model order (the load worker), and one set
 * of parts every model is collected into (a run's plan on the main thread).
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
import {
   collectModelBuildPlan,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
   mergeBuildPlanParts,
   type BuildPlanParts,
} from "./build_plan";
import { newCrossFileCompanions } from "./materialize_compile";
import { installSettings } from "../../../test_helpers/settings_env";

const dirs: string[] = [];
const connections: DuckDBConnection[] = [];
afterAll(async () => {
   for (const c of connections) await c.close().catch(() => {});
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

function reader(overlay: ReadonlyMap<string, string>): URLReader {
   return {
      readURL: async (url: URL) =>
         overlay.get(url.href) ?? fs.readFileSync(url, "utf8"),
   };
}

type Mode = "per-model parts" | "shared parts";
const MODES: Mode[] = ["per-model parts", "shared parts"];

/** Plan `files` as one package; `models` are its model list, in order. */
async function planPackage(
   files: Record<string, string>,
   models: string[],
   mode: Mode,
): Promise<BuildPlanParts> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dot-directory-plan-"));
   dirs.push(dir);
   for (const [p, text] of Object.entries(files)) {
      fs.mkdirSync(path.dirname(path.join(dir, p)), { recursive: true });
      fs.writeFileSync(path.join(dir, p), text);
   }
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   connections.push(duckdb);
   const conns = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   const { restore } = installSettings({ env: {} });
   try {
      const base = pathToFileURL(dir + "/");
      const parts = emptyBuildPlanParts();
      const crossFileCompanions = newCrossFileCompanions();
      for (const modelPath of models) {
         const runtime = new Runtime({
            urlReader: reader(new Map()),
            connections: conns,
         });
         const materializer = runtime.loadModel(new URL(modelPath, base), {
            importBaseURL: base,
         });
         const own = mode === "shared parts" ? parts : emptyBuildPlanParts();
         await collectModelBuildPlan(own, {
            modelPath,
            packagePath: dir,
            materializer,
            malloyModel: await materializer.getModel(),
            runtime,
            crossFileCompanions,
            getRuntime: async (overlay) => ({
               runtime: new Runtime({
                  urlReader: reader(overlay),
                  connections: conns,
               }),
               importBaseURL: base,
            }),
         });
         if (mode === "per-model parts") mergeBuildPlanParts(parts, own);
      }
      return parts;
   } finally {
      restore();
   }
}

/** The planned sources and their edges, by name. */
function outcome(parts: BuildPlanParts) {
   const plan = derivePackagePlan(
      finishBuildPlan(parts, {
         connectionDigests: { duckdb: "digest" },
         connections: new Map(),
         versionScoped: false,
         keepIncrementalUnbuildable: true,
      }),
      null,
   ).plan;
   const name = (id: string) => id.split("@")[0];
   return {
      planned: Object.values(plan?.sources ?? {})
         .map((s) => s.name)
         .sort(),
      edges: [
         ...new Set(
            (plan?.graphs ?? [])
               .flatMap((g) => g.nodes.flat())
               .flatMap((n) =>
                  (n.dependsOn ?? []).map(
                     (d) => `${name(n.sourceID)}<-${name(d)}`,
                  ),
               ),
         ),
      ].sort(),
   };
}

const SHARED = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
#@ persist name="dd_a"
source: a is raw -> { group_by: a, b }
#(materialize) name="dd_c"
source: c is a extend { where: a > 0 }
#@ persist name="dd_u"
source: unrelated is raw -> { group_by: b }
`;

const importing = (dir: string, name: string) =>
   `##! experimental { persistence }
import { ${name} } from "${dir}/base.malloy"
source: s is ${name} extend { measure: n is count() }
`;

describe("a stored source declared under a dot-directory", () => {
   for (const mode of MODES) {
      it(`plans only the sources a model reaches (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": SHARED,
               "m.malloy": importing(".shared", "a"),
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts).planned).toEqual(["a"]);
      });

      it(`plans the parent an extension it reaches builds over (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": SHARED,
               "m.malloy": importing(".shared", "c"),
               "m2.malloy": importing(".shared", "a"),
            },
            ["m.malloy", "m2.malloy"],
            mode,
         );
         expect(outcome(parts)).toEqual({
            planned: ["a", "c"],
            edges: ["c<-a"],
         });
      });

      it(`plans one under a directory whose name starts with two dots (${mode})`, async () => {
         const parts = await planPackage(
            {
               "..shared/base.malloy": SHARED,
               "m.malloy": importing("..shared", "a"),
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts).planned).toEqual(["a"]);
      });
   }
});
