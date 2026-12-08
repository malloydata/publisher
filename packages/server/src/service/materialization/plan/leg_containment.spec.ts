// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Per-leg containment: a throw in one leg of a model file's plan costs only
 * that leg's sources in that file, reported as omitted under the leg's code;
 * the other legs, and the other files, still plan, and nothing the failed leg
 * half-wrote is left behind.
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
import { BuildCancelledError } from "../domain/build_cancelled";
import { checkpointParts, runContainedLeg } from "./leg_containment";
import * as materializeCompile from "./materialize_compile";
import { installSettings } from "../../../test_helpers/settings_env";
import { testFileURL } from "../../../test_helpers/test_file_url";

/** A model file's URL, for the hand-made parts below. */
const M = testFileURL("m.malloy");

const duckdb = new DuckDBConnection("duckdb", ":memory:");
const connections = new FixedConnectionMap(
   new Map([["duckdb", duckdb]]),
   "duckdb",
);
const dirs: string[] = [];
afterAll(async () => {
   await duckdb.close();
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

function reader(overlay: ReadonlyMap<string, string>): URLReader {
   return {
      readURL: async (url: URL) =>
         overlay.get(url.href) ?? fs.readFileSync(url, "utf8"),
   };
}

/**
 * Plan each of `files` (model path to text) into one package's parts, in
 * order, as a load does. `walkThrowsIn` names the model whose `#@ persist`
 * walk throws (Malloy's build targets fail), standing in for any throw in
 * that leg.
 */
async function planPackage(
   files: Record<string, string>,
   walkThrowsIn: string | undefined,
): Promise<{ parts: BuildPlanParts; dir: string }> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "leg-containment-"));
   dirs.push(dir);
   for (const [p, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, p), text);
   }
   const { restore } = installSettings({
      env: {},
   });
   try {
      const base = pathToFileURL(dir + "/");
      const parts = emptyBuildPlanParts();
      for (const modelPath of Object.keys(files)) {
         const runtime = new Runtime({
            urlReader: reader(new Map()),
            connections,
         });
         const materializer = runtime.loadModel(new URL(modelPath, base), {
            importBaseURL: base,
         });
         const own = emptyBuildPlanParts();
         await collectModelBuildPlan(own, {
            modelPath,
            packagePath: dir,
            materializer,
            malloyModel: await materializer.getModel(),
            runtime,
            getRuntime: async (overlay) => {
               const companion = new Runtime({
                  urlReader: reader(overlay),
                  connections,
               });
               // The #@ persist leg's companion appends `<s>__persist`
               // build sources; only its compile fails here.
               if (
                  modelPath === walkThrowsIn &&
                  [...overlay.values()].some((t) => t.includes("__persist"))
               ) {
                  companion.getBuildTargets = async () => {
                     throw new Error(
                        "build targets failed: SELECT 'secret-value'",
                     );
                  };
               }
               return { runtime: companion, importBaseURL: base };
            },
         });
         mergeBuildPlanParts(parts, own);
      }
      return { parts, dir: pathToFileURL(dir).pathname };
   } finally {
      restore();
   }
}

function wirePlan(parts: BuildPlanParts) {
   return derivePackagePlan(
      finishBuildPlan(parts, {
         connectionDigests: { duckdb: "digest" },
         connections: new Map(),
         versionScoped: false,
         keepIncrementalUnbuildable: true,
      }),
      null,
   ).plan;
}

const A = `##! experimental.persistence
source: base is duckdb.sql("select 1 as a, 'x' as b")
#@ persist name="a_persist"
source: p is base -> { group_by: a, b }
#(materialize) name="a_mat"
source: m is base extend { measure: n is count() }
`;

const B = `##! experimental.persistence
source: other is duckdb.sql("select 2 as c")
#@ persist name="b_persist"
source: q is other -> { group_by: c }
`;

describe("a model file whose #@ persist walk throws", () => {
   it("omits that file's #@ persist sources as persist_companion_failed, and plans everything else", async () => {
      const good = await planPackage(
         { "a.malloy": A, "b.malloy": B },
         undefined,
      );
      const goodWire = wirePlan(good.parts);
      const names = (w: typeof goodWire) =>
         Object.values(w?.sources ?? {})
            .map((s) => s.name)
            .sort();
      expect(names(goodWire)).toEqual(["m", "p", "q"]);
      expect(goodWire?.omittedSources).toEqual([]);

      const bad = await planPackage(
         { "a.malloy": A, "b.malloy": B },
         "a.malloy",
      );
      const wire = wirePlan(bad.parts);
      // The materialize leg of the same file, and the other file, still plan.
      expect(names(wire)).toEqual(["m", "q"]);
      expect(
         wire?.omittedSources?.map((o) => ({
            ...o,
            sourceID: o.sourceID.replace(bad.dir, "<pkg>"),
         })),
      ).toEqual([
         {
            sourceID: "p@file://<pkg>/a.malloy",
            reason: "persist_companion_failed",
         },
      ]);
      expect(wire?.omittedFiles).toEqual([]);
      // Nothing of the failed walk is left: no build names `p`.
      expect(JSON.stringify(bad.parts.builds)).not.toContain('"p@');
   });
});

describe("runContainedLeg", () => {
   const parts = () => {
      const p = emptyBuildPlanParts();
      p.accessReads = ["t0"];
      p.tables[`kept@${M}`] = { kind: "persist" } as never;
      return p;
   };

   it("rolls back everything a throwing leg wrote, and names its sources under its code", async () => {
      const p = parts();
      const before = JSON.stringify(p);
      const out = await runContainedLeg(
         p,
         {
            kind: "persist",
            file: M,
            sourceIDs: () => [`s@${M}`],
         },
         async () => {
            p.tables[`half@${M}`] = { kind: "persist" } as never;
            p.builds.push({ order: [] } as never);
            p.accessReads = ["t0", "t1"];
            p.persistedViews["x"] = {} as never;
            throw new Error("leg failed");
         },
      );
      expect(JSON.stringify(p)).toBe(before);
      expect(out.ok).toBe(false);
      if (out.ok) return;
      expect(out.failure.kind).toBe("persist");
      expect(out.omitted).toEqual([
         { sourceID: `s@${M}`, reason: "persist_companion_failed" },
      ]);
   });

   it("names the file when the leg cannot name its sources", async () => {
      const out = await runContainedLeg(
         parts(),
         {
            kind: "rollup",
            file: `${M}.preaggregate.malloy`,
            sourceIDs: () => {
               throw new Error("unreadable");
            },
         },
         async () => {
            throw new Error("leg failed");
         },
      );
      expect(out.ok ? [] : out.omitted).toEqual([
         {
            file: `${M}.preaggregate.malloy`,
            reason: "rollup_companion_failed",
         },
      ]);
   });

   it("passes a leg's value through, and leaves what it wrote", async () => {
      const p = parts();
      const out = await runContainedLeg(
         p,
         { kind: "materialize", file: M },
         async () => {
            p.tables[`new@${M}`] = { kind: "materialize" } as never;
            return 7;
         },
      );
      expect(out).toEqual({ ok: true, value: 7 });
      expect(Object.keys(p.tables)).toContain(`new@${M}`);
   });

   it("lets a cancelled build through", async () => {
      await expect(
         runContainedLeg(
            parts(),
            { kind: "materialize", file: M },
            async () => {
               throw new BuildCancelledError();
            },
         ),
      ).rejects.toBeInstanceOf(BuildCancelledError);
   });

   it("a checkpoint restores in place, keeping the caller's references", () => {
      const p = parts();
      const tables = p.tables;
      const builds = p.builds;
      const checkpoint = checkpointParts(p);
      p.tables["x"] = {} as never;
      p.tables[`kept@${M}`] = { kind: "replaced" } as never;
      p.builds.push({} as never);
      checkpoint.restore();
      expect(p.tables).toBe(tables);
      expect(p.builds).toBe(builds);
      expect(p.tables).toEqual({ [`kept@${M}`]: { kind: "persist" } } as never);
      expect(p.builds).toEqual([]);
   });

   it("a released checkpoint keeps what the leg wrote, in the caller's own records", () => {
      const p = parts();
      const tables = p.tables;
      const checkpoint = checkpointParts(p);
      p.tables["x"] = { kind: "persist" } as never;
      checkpoint.release();
      expect(p.tables).toBe(tables);
      expect(Object.keys(p.tables).sort()).toEqual([`kept@${M}`, "x"]);
   });

   it("keeps a malformed finding the leg wrote before it threw, and drops the rest", async () => {
      const p = parts();
      const malformed = {
         route: "@",
         outcome: "malformed",
         code: "persist-not-materializable",
         message: "bad",
      };
      await runContainedLeg(p, { kind: "persist", file: M }, async () => {
         p.annotationFindings.push(
            malformed as never,
            {
               route: "@",
               outcome: "unservable",
               code: "persist-not-built",
               message: "refused",
            } as never,
         );
         p.modelGateLines.nameProblems.push({} as never);
         throw new Error("leg failed");
      });
      expect(p.annotationFindings).toEqual([malformed] as never);
      expect(p.modelGateLines.nameProblems).toHaveLength(1);
   });

   it("drops the entries the failed leg added to a shared cache, and keeps the others", async () => {
      const cache = new Map<string, unknown>([["before", 1]]);
      await runContainedLeg(
         parts(),
         { kind: "materialize", file: M, caches: [cache] },
         async () => {
            cache.set("during", 2);
            throw new Error("leg failed");
         },
      );
      expect([...cache.keys()]).toEqual(["before"]);
   });
});

describe("a model file whose #(materialize) leg throws", () => {
   const C = `source: ops is duckdb.sql("select 1 as id, 'aa' as carrier") extend {
  measure: n is count()
  #(materialize) name="ops_by_carrier"
  view: by_carrier is { group_by: carrier; aggregate: n }
}
#(materialize) name="ops_t"
source: ops_m is ops extend {}
`;

   it("omits its views and rollups too, since they read its stored bases, and keeps the other file", async () => {
      const original = materializeCompile.tryCompileMaterializeCompanion;
      const spy = spyOn(
         materializeCompile,
         "tryCompileMaterializeCompanion",
      ).mockImplementation(async (args) => {
         if (args.modelPath === "c.malloy") {
            throw new Error("materialize leg failed");
         }
         return original(args);
      });
      try {
         const bad = await planPackage(
            { "c.malloy": C, "b.malloy": B },
            undefined,
         );
         const wire = wirePlan(bad.parts);
         expect(
            Object.values(wire?.sources ?? {})
               .map((s) => s.name)
               .sort(),
         ).toEqual(["q"]);
         expect(
            wire?.omittedFiles?.map((o) => ({
               ...o,
               file: o.file.replace(bad.dir, "<pkg>"),
            })),
         ).toEqual([
            {
               file: "file://<pkg>/c.malloy",
               reason: "materialize_companion_failed",
            },
            {
               file: "file://<pkg>/c.malloy.persist-view.malloy",
               reason: "persisted_view_companion_failed",
            },
            {
               file: "file://<pkg>/c.malloy.preaggregate.malloy",
               reason: "rollup_companion_failed",
            },
         ]);
      } finally {
         spy.mockRestore();
      }
   });
});
