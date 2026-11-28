// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Per-leg containment over whole packages, each case planned both ways a
 * package is: per-model parts merged in model order (the load worker), and
 * one set of parts every model is collected into (a run's plan on the main
 * thread). What a contained throw must not do:
 *
 *  - open the load gate: a malformed finding the leg wrote before it threw
 *    still fails the load;
 *  - leave a dangling chain: an extension in another file over a source the
 *    failed leg would have stored is refused, never built over a table no
 *    build writes;
 *  - leave no trace: a `#@ persist` source whose declaring file's leg failed
 *    stays omitted, even when another file imports it.
 */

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
import * as persistSourceFields from "./persist_source_fields";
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
   legThrowsIn?: string,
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
               // The persist leg asks its companion's compile for targets.
               if (modelPath === legThrowsIn) {
                  generated.getBuildTargets = async () => {
                     throw new Error("injected: the persist leg fails");
                  };
               }
               return { runtime: generated, importBaseURL: base };
            },
         });
         if (mode === "per-model parts") mergeBuildPlanParts(parts, own);
      }
      return parts;
   } finally {
      restore();
   }
}

/** The plan's gate text, planned sources, refusals and omissions, by name. */
function outcome(parts: BuildPlanParts) {
   const packagePlan = derivePackagePlan(
      finishBuildPlan(parts, {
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
         enforceCollisions: true,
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

const FLAGS = "##! experimental { persistence parameters }\n";

describe("a malformed finding written before the leg throws", () => {
   const M = `${FLAGS}source: t is duckdb.table('t.csv')
#@ persist
source: bad is t extend { where: a > 0 }
#@ persist name="q_t"
source: q is t -> { group_by: a, b }
`;
   const O = `${FLAGS}#@ persist name="o_t"
source: o is duckdb.table('t.csv') -> { group_by: a }
`;
   for (const mode of MODES) {
      it(`still fails the load (${mode})`, async () => {
         const clean = outcome(
            await planPackage({ "m.malloy": M, "o.malloy": O }, mode),
         );
         expect(clean.gate).toContain("[persist-not-materializable]");
         const original = persistSourceFields.declaredStorage;
         const spy = spyOn(
            persistSourceFields,
            "declaredStorage",
         ).mockImplementation((source) => {
            // Thrown while its table is recorded, after the companion: a
            // throw the companion's own per-source check would catch is not
            // a leg failure.
            if (
               (source as { name: string }).name === "q" &&
               new Error().stack?.includes("recordPersistTable")
            ) {
               throw new Error("injected: a later source's planning throws");
            }
            return original(source);
         });
         let failed: ReturnType<typeof outcome>;
         try {
            failed = outcome(
               await planPackage({ "m.malloy": M, "o.malloy": O }, mode),
            );
         } finally {
            spy.mockRestore();
         }
         // The gate is exactly what it was without the throw.
         expect(failed.gate).toBe(clean.gate);
         // `bad` is no source the persist leg owns (it is table-shaped, an
         // invalid annotation), so the leg's failure omits only `q`.
         expect(failed.omitted).toEqual(["q: persist_companion_failed"]);
         expect(failed.planned).toEqual(["o"]);
      });
   }
});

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

describe("a #@ persist leg that throws, with a file that imports its sources", () => {
   const A = `${FLAGS}#@ persist name="p_t"
source: p is duckdb.table('t.csv') -> { group_by: a }
`;
   const B = `${FLAGS}import "a.malloy"
#@ persist name="q_t"
source: q is duckdb.table('t.csv') -> { group_by: b }
`;
   for (const mode of MODES) {
      it(`leaves the declarer's sources omitted, not planned from the importer (${mode})`, async () => {
         const out = outcome(
            await planPackage(
               { "a.malloy": A, "b.malloy": B },
               mode,
               "a.malloy",
            ),
         );
         expect(out.planned).toEqual(["q"]);
         expect(out.omitted).toEqual(["p: persist_companion_failed"]);
      });

      it(`costs the importer only its own sources (${mode})`, async () => {
         const out = outcome(
            await planPackage(
               { "a.malloy": A, "b.malloy": B },
               mode,
               "b.malloy",
            ),
         );
         expect(out.planned).toEqual(["p"]);
         expect(out.omitted).toEqual(["q: persist_companion_failed"]);
      });
   }
});

describe("a declarer whose #@ persist leg throws, with an importer that chains on its source", () => {
   const A = `${FLAGS}#@ persist name="p_t"
source: p is duckdb.table('t.csv') -> { group_by: a, b }
`;
   const B = `${FLAGS}import "a.malloy"
#@ persist name="q_t"
source: q is p -> { group_by: b }
`;
   for (const mode of MODES) {
      it(`leaves no graph node for the omitted source, and refuses the chain (${mode})`, async () => {
         const clean = outcome(
            await planPackage({ "a.malloy": A, "b.malloy": B }, mode),
         );
         expect(clean.planned).toEqual(["p", "q"]);
         expect(clean.edges).toEqual(["q<-p"]);
         const out = outcome(
            await planPackage(
               { "a.malloy": A, "b.malloy": B },
               mode,
               "a.malloy",
            ),
         );
         expect(out.planned).toEqual([]);
         expect(out.nodes).toEqual([]);
         expect(out.refused).toEqual(["q: upstream_table_unusable"]);
         expect(out.omitted).toEqual(["p: persist_companion_failed"]);
      });
   }
});

describe("an invalid incremental declaration on a source the failed leg had planned", () => {
   const M = `${FLAGS}source: t is duckdb.table('t.csv')
#@ persist name="p_t" refresh="weekly"
source: p is t -> { group_by: a, b }
#@ persist name="q_t"
source: q is t -> { group_by: b }
`;
   for (const mode of MODES) {
      it(`still fails the load (${mode})`, async () => {
         const clean = outcome(await planPackage({ "m.malloy": M }, mode));
         expect(clean.gate).toContain("is not a refresh mode");
         const original = persistSourceFields.declaredStorage;
         // `q` is planned after `p`, so `p` is planned when the leg throws.
         const spy = spyOn(
            persistSourceFields,
            "declaredStorage",
         ).mockImplementation((source) => {
            // Thrown while its table is recorded, after the companion: a
            // throw the companion's own per-source check would catch is not
            // a leg failure.
            if (
               (source as { name: string }).name === "q" &&
               new Error().stack?.includes("recordPersistTable")
            ) {
               throw new Error("injected: a later source's planning throws");
            }
            return original(source);
         });
         let failed: ReturnType<typeof outcome>;
         try {
            failed = outcome(await planPackage({ "m.malloy": M }, mode));
         } finally {
            spy.mockRestore();
         }
         expect(failed.planned).toEqual([]);
         expect(failed.gate).toContain("is not a refresh mode");
      });
   }
});
