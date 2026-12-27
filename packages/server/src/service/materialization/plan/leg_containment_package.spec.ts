// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Per-leg containment over whole packages, each case planned both ways a
 * package is: per-model parts merged in model order (the load worker), and
 * one set of parts every model is collected into (a run's plan on the main
 * thread). What a contained throw must not do:
 *
 *  - leave a dangling chain: an extension in another file over a source the
 *    failed leg would have stored is refused, never built over a table no
 *    build writes.
 */

import {
   storedAddressFor,
   withStoredAddress,
} from "../../../test_helpers/text_address_packages";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it, spyOn } from "bun:test";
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
import { runLoadGateText } from "./build_plan_compile";
import * as materializePlan from "./materialize_plan";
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

/** Plan `files` as one package, in model order. */
async function planPackage(
   files: Record<string, string>,
   mode: Mode,
): Promise<BuildPlanParts> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "leg-containment-pkg-"));
   dirs.push(dir);
   fs.writeFileSync(path.join(dir, "t.csv"), "a,b\n1,x\n2,y\n");
   for (const [p, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, p), text);
   }
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   connections.push(duckdb);
   const conns = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   const { restore } = installSettings({
      env: {},
   });
   try {
      const base = pathToFileURL(dir + "/");
      const parts = emptyBuildPlanParts();
      const crossFileCompanions = newCrossFileCompanions();
      for (const modelPath of Object.keys(files)) {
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
            getRuntime: async (overlay) => {
               const generated = new Runtime({
                  urlReader: reader(overlay),
                  connections: conns,
               });
               return { runtime: generated, importBaseURL: base };
            },
         });
         if (mode === "per-model parts") mergeBuildPlanParts(parts, own);
      }
      return await withStoredAddress(parts, dir);
   } finally {
      restore();
   }
}

/** The plan's gate text, planned sources, refusals and omissions, by name. */
function outcome(parts: BuildPlanParts) {
   const packagePlan = derivePackagePlan(
      finishBuildPlan(parts, {
         ...storedAddressFor(parts),
         connectionDigests: { duckdb: "digest" },
         connections: new Map(),
         versionScoped: false,
         keepIncrementalUnbuildable: true,
      }),
      null,
   );
   const plan = packagePlan.plan;
   const name = (id: string) => id.split("@")[0];
   return {
      gate: runLoadGateText(packagePlan, {
         versionScoped: false,
      }),
      planned: Object.values(plan?.sources ?? {})
         .map((s) => s.name)
         .sort(),
      edges: (plan?.graphs ?? [])
         .flatMap((g) => g.nodes.flat())
         .flatMap((n) =>
            (n.dependsOn ?? []).map((d) => `${name(n.sourceID)}<-${name(d)}`),
         )
         .sort(),
      nodes: (plan?.graphs ?? [])
         .flatMap((g) => g.nodes.flat())
         .map((n) => name(n.sourceID))
         .sort(),
      refused: Object.values(plan?.refusedSources ?? {})
         .map((r) => `${r.name}: ${r.reason}`)
         .sort(),
      omitted: [
         ...(plan?.omittedSources ?? []).map(
            (o) => `${name(o.sourceID)}: ${o.reason}`,
         ),
         ...(plan?.omittedFiles ?? []).map(
            (o) => `${path.basename(o.file)}: ${o.reason}`,
         ),
      ].sort(),
   };
}

describe("a #(materialize) leg that throws, with an extension of its source in another file", () => {
   const A = `source: base is duckdb.table('t.csv') extend { measure: n is count() }
#(materialize) name="a_m_t"
source: a_m is base -> { group_by: a, b }
`;
   const B = `import "a.malloy"
#(materialize) name="b_e_t"
source: b_e is a_m extend { where: a > 0 }
`;
   for (const mode of MODES) {
      it(`refuses the extension rather than chain it over a table no build writes (${mode})`, async () => {
         const clean = outcome(
            await planPackage({ "a.malloy": A, "b.malloy": B }, mode),
         );
         expect(clean.planned).toEqual(["a_m", "b_e"]);
         expect(clean.edges).toEqual(["b_e<-a_m"]);
         const original = materializePlan.extensionFullRefreshFinding;
         // Thrown after a.malloy's companion compiled and was shared.
         const spy = spyOn(
            materializePlan,
            "extensionFullRefreshFinding",
         ).mockImplementation((plan, modelPath) => {
            if (modelPath === "a.malloy") {
               throw new Error("injected after the companion compiled");
            }
            return original(plan, modelPath);
         });
         let failed: ReturnType<typeof outcome>;
         try {
            failed = outcome(
               await planPackage({ "a.malloy": A, "b.malloy": B }, mode),
            );
         } finally {
            spy.mockRestore();
         }
         expect(failed.planned).toEqual([]);
         expect(failed.edges).toEqual([]);
         expect(failed.refused).toEqual(["b_e: upstream_table_unusable"]);
         expect(failed.omitted).toContain(
            "a.malloy: materialize_companion_failed",
         );
      });
   }
});
