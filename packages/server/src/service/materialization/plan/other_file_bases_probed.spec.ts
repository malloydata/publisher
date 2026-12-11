// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored base another model's downstream reaches before the base's own
 * model is collected is planned by `otherFileBases` with the same probe
 * the base's own collection uses, so the cached plan is the one the
 * package builds: a dimension that reads the query time zone is left out
 * of the table in both. A file whose build targets cannot be walked is left
 * out alone, with a finding that names it.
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
   newCrossFileCompanions,
   otherFileBases,
   tryCompileMaterializeCompanion,
} from "./materialize_compile";
import { GeneratedFiles } from "../text/generated_files";
import { modelDefOf } from "../../governance/ir/compiled_model";
import { collectPlanDiagnostics } from "./plan_diagnostics";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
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

const A = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS k, TIMESTAMP '2026-01-01 03:00:00' AS ts")
#(materialize) name="pb_a"
source: a is raw extend { dimension: hr is hour(ts) }
`;

describe("otherFileBases", () => {
   it("plans a base the way its own model's collection does, probed", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "other-file-probed-"));
      dirs.push(dir);
      fs.writeFileSync(path.join(dir, "a.malloy"), A);
      const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
      connections.push(duckdb);
      const conns = new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      );
      const { restore } = installSettings({ env: {} });
      try {
         const base = pathToFileURL(dir + "/");
         const out = await otherFileBases(
            {
               packagePath: dir,
               modelPath: "m.malloy",
               crossFileCompanions: newCrossFileCompanions(),
               getRuntime: async (overlay) => ({
                  runtime: new Runtime({
                     urlReader: reader(overlay),
                     connections: conns,
                  }),
                  importBaseURL: base,
               }),
            },
            [path.join(dir, "a.malloy")],
         );
         const plan = out
            .get(path.join(dir, "a.malloy"))
            ?.plans.find((p) => p.sourceName === "a");
         expect(plan?.leftOut?.map((d) => d.dimension)).toEqual(["hr"]);
         expect(plan?.columns.map((c) => c.column)).not.toContain("hr");
      } finally {
         restore();
      }
   });
});

describe("otherFileBases, when one file's build targets cannot be walked", () => {
   it("records why, naming the file, and keeps the others", async () => {
      const companion = (getBuildTargets: () => Promise<unknown>) =>
         Promise.resolve({
            text: "",
            modelFile: "",
            modelDef: { contents: {} },
            generated: {
               plans: [],
               files: new Map(),
               model: {},
               runtime: { getBuildTargets },
            },
         } as never);
      const companions = newCrossFileCompanions();
      companions.set(
         "/pkg/bad.malloy",
         companion(async () => {
            throw Object.assign(new Error("walk failed"), {
               code: "walk_unavailable",
            });
         }),
      );
      companions.set(
         "/pkg/good.malloy",
         companion(async () => ({ connections: [], unbuildable: [] })),
      );
      const diagnostics: PlanDiagnostic[] = [];
      const out = await collectPlanDiagnostics(diagnostics, () =>
         otherFileBases(
            {
               packagePath: "/pkg",
               modelPath: "m.malloy",
               getRuntime: (() => {
                  throw new Error("not compiled here");
               }) as never,
               crossFileCompanions: companions,
            },
            ["/pkg/bad.malloy", "/pkg/good.malloy"],
         ),
      );
      expect([...out.keys()]).toEqual(["/pkg/good.malloy"]);
      expect(
         diagnostics.map((d) => ({
            code: d.code,
            level: d.level,
            parentFile: d.fields.parentFile,
            cause: d.fields.code,
         })),
      ).toEqual([
         {
            code: "cross_file_parent_unplanned",
            level: "warn",
            parentFile: "bad.malloy",
            cause: "walk_unavailable",
         },
      ]);
   });
});

describe("otherFileBases, when another file's companion cannot be compiled", () => {
   it("records why, naming the file", async () => {
      const diagnostics: PlanDiagnostic[] = [];
      const out = await collectPlanDiagnostics(diagnostics, () =>
         otherFileBases(
            {
               packagePath: "/pkg",
               modelPath: "m.malloy",
               getRuntime: (async () => {
                  throw Object.assign(new Error("no runtime"), {
                     code: "runtime_unavailable",
                  });
               }) as never,
               crossFileCompanions: newCrossFileCompanions(),
            },
            ["/pkg/a.malloy"],
         ),
      );
      expect([...out.keys()]).toEqual([]);
      expect(
         diagnostics.map((d) => ({
            code: d.code,
            parentFile: d.fields.parentFile,
            cause: d.fields.code,
         })),
      ).toEqual([
         {
            code: "cross_file_parent_unplanned",
            parentFile: "a.malloy",
            cause: "runtime_unavailable",
         },
      ]);
   });
});

describe("a model's companion shared with later models, when its text cannot be read", () => {
   it("records why, naming the file, and keeps its own plan", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "warm-read-"));
      dirs.push(dir);
      fs.writeFileSync(path.join(dir, "a.malloy"), A);
      const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
      connections.push(duckdb);
      const conns = new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      );
      const { restore } = installSettings({ env: {} });
      const spy = spyOn(GeneratedFiles.prototype, "read").mockImplementation(
         async () => {
            throw Object.assign(new Error("unreadable"), {
               code: "text_unreadable",
            });
         },
      );
      try {
         const base = pathToFileURL(dir + "/");
         const runtime = new Runtime({
            urlReader: reader(new Map()),
            connections: conns,
         });
         const materializer = runtime.loadModel(new URL("a.malloy", base), {
            importBaseURL: base,
         });
         const def = modelDefOf(await materializer.getModel());
         const companions = newCrossFileCompanions();
         const diagnostics: PlanDiagnostic[] = [];
         const result = await collectPlanDiagnostics(diagnostics, async () => {
            const out = await tryCompileMaterializeCompanion({
               packagePath: dir,
               modelPath: "a.malloy",
               contents: (def.contents ?? {}) as Record<string, unknown>,
               givens: (def.givens ?? {}) as Record<string, unknown>,
               getRuntime: async (overlay) => ({
                  runtime: new Runtime({
                     urlReader: reader(overlay),
                     connections: conns,
                  }),
                  importBaseURL: base,
               }),
               crossFileCompanions: companions,
            });
            await companions.get(path.join(dir, "a.malloy"));
            return out;
         });
         expect(result.generated).toBeDefined();
         expect(
            diagnostics.map((d) => ({
               code: d.code,
               parentFile: d.fields.parentFile,
               cause: d.fields.code,
            })),
         ).toEqual([
            {
               code: "cross_file_parent_unplanned",
               parentFile: "a.malloy",
               cause: "text_unreadable",
            },
         ]);
      } finally {
         spy.mockRestore();
         restore();
      }
   });
});
