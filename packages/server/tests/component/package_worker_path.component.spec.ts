// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Integration test: exercise `Package.create` with the package-load
 * worker pool enabled (PACKAGE_LOAD_WORKERS=1).
 *
 * Validates that the worker-load path:
 *   - reads the manifest, probes embedded databases, and compiles
 *     every model in a single off-thread job
 *   - produces a live `Package` whose `Model`s have populated
 *     `modelDef` / `sources` / `queries`
 *   - hydrates the `ModelMaterializer` from `modelDef` on first
 *     query (no recompile) — verified end-to-end by running a
 *     query through the resulting Model and getting a result
 *
 * Kept separate from `package.spec.ts` so the existing tests keep
 * running on the in-process path without paying worker startup cost.
 *
 * Pool reuse strategy: one `PackageLoadPool` shared across all
 * cases in this file. Spawning a fresh worker per test crashes Bun
 * (segfault) because DuckDB's native bindings don't tolerate being
 * loaded concurrently into multiple worker isolates of the same Bun
 * process. Production uses one pool; this matches.
 */
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { logger } from "../../src/logger";
import * as materializationMetrics from "../../src/materialization_metrics";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../../src/service/package/load/package_load_pool";
import { packageFromFolder } from "../../src/service/package/load_package";
import { Package } from "../../src/service/package/package";
import {
   duckdbMalloyConfig,
   usePackageLoadPool,
} from "../../src/test_helpers/temp_package";

describe("Package.create via worker pool", () => {
   let tempDir: string;
   const workers = usePackageLoadPool();

   beforeEach(() => {
      tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-pkg-worker-"));
   });

   afterEach(() => {
      if (tempDir) {
         // tempDir gets wiped by Package.create on failure (it's the
         // staging-cleanup path); ignore ENOENT here.
         try {
            fs.rmSync(tempDir, { recursive: true, force: true });
         } catch {
            /* already gone */
         }
         tempDir = "";
      }
   });

   function writeManifest(): void {
      fs.writeFileSync(
         path.join(tempDir, "publisher.json"),
         JSON.stringify({ name: "pkg", description: "test package" }),
      );
   }

   it("loads a package end-to-end and serves a query through the hydrated materializer", async () => {
      writeManifest();
      // Define `total_v` as a *view* on the source so the query
      // builder's `run: nums -> total_v` form resolves. (Top-level
      // queries take the `run: total_q` form — orthogonal path that
      // the in-process tests already cover.)
      fs.writeFileSync(
         path.join(tempDir, "trivial.malloy"),
         `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  view: total_v is { aggregate: total }
}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(pkg).toBeInstanceOf(Package);
         expect(pkg.getModelPaths()).toEqual(["trivial.malloy"]);

         const model = pkg.getModel("trivial.malloy");
         expect(model).toBeDefined();
         const apiModel = (await model!.getModel()) as {
            modelDef?: string;
            sources?: { name?: string }[];
         };
         expect(apiModel.modelDef).toBeDefined();
         expect(apiModel.sources?.[0]?.name).toBe("nums");

         // First query against the package — hydrates the
         // ModelMaterializer from the worker's modelDef without a
         // recompile, then runs the SQL against the *main thread's*
         // DuckDB connection (the only one with the in-memory `nums`
         // source loaded via duckdb.sql()).
         const { result } = await model!.runQuery(unrecordedAudit(), {
            sourceName: "nums",
            queryName: "total_v",
         });
         expect(result.data).toBeDefined();
      } finally {
         await duckdb.close();
      }
   });

   it("propagates a per-model compile failure as a thrown error from Package.create", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "broken.malloy"),
         `source: bad is duckdb.sql("select 1 as a") extend {
  measure: oops is THIS_FUNC_DOES_NOT_EXIST(a)
}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         await expect(
            packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            }),
         ).rejects.toBeInstanceOf(Error);
      } finally {
         await duckdb.close();
      }
   });

   it("validates and surfaces a valid #(authorize) model through the worker", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "gated.malloy"),
         `##! experimental.givens

#(secure)
given:
  ROLE :: string

#(authorize) 'analyst' = $ROLE
source: gated is duckdb.sql("select 1 as id") extend {}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         const model = pkg.getModel("gated.malloy");
         const apiModel = (await model!.getModel()) as {
            sources?: { name?: string; authorize?: string[] }[];
         };
         // The worker validated the gate (no throw) and surfaced the effective
         // expression list — proves worker-path validation runs.
         expect(apiModel.sources?.[0]?.authorize).toEqual([
            "'analyst' = $ROLE",
         ]);
         expect(model!.getAuthorize("gated")).toEqual(["'analyst' = $ROLE"]);
      } finally {
         await duckdb.close();
      }
   });

   // DEPRECATED FEATURE COVERAGE — delete together with
   // `.malloynb` notebooks (see RELEASE_NOTES deprecations).
   describe("deprecated: .malloynb notebooks", () => {
      it("validates and surfaces a `#(authorize) true` admit-all gate through the worker — the notebook branch's load-assert copy stays in step with Model.create", async () => {
         writeManifest();
         fs.writeFileSync(
            path.join(tempDir, "gated.malloynb"),
            `>>>malloy
#(authorize) true
source: gated is duckdb.sql("select 1 as id") extend {}`,
         );

         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            const model = pkg.getModel("gated.malloynb");
            // The worker's notebook branch compiled the admit-all probe (no
            // throw) and surfaced the effective expression — proves the
            // notebook's own `assertAuthorizeGrammarValid` call agrees with
            // Model.create's on `true`.
            expect(model!.getAuthorize("gated")).toEqual(["true"]);
         } finally {
            await duckdb.close();
         }
      });

      it("validates a valid #(authorize) source in a .malloynb notebook through the worker", async () => {
         writeManifest();
         fs.writeFileSync(
            path.join(tempDir, "gated.malloynb"),
            `>>>markdown
# Gated notebook

>>>malloy
##! experimental.givens

#(secure)
given:
  ROLE :: string

#(authorize) 'analyst' = $ROLE
source: gated is duckdb.sql("select 1 as id") extend {}`,
         );

         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            const model = pkg.getModel("gated.malloynb");
            // compileNotebookModel ran authorize validation (no throw) and
            // surfaced the gate — the notebook compile path was previously
            // unexercised by tests.
            expect(model!.getAuthorize("gated")).toEqual(["'analyst' = $ROLE"]);
         } finally {
            await duckdb.close();
         }
      });

      it("rejects a .malloynb notebook whose #(authorize) references an unknown given", async () => {
         writeManifest();
         fs.writeFileSync(
            path.join(tempDir, "badgate.malloynb"),
            `>>>malloy
##! experimental.givens

#(secure)
given:
  ROLE :: string

#(authorize) 'x' = $NOPE
source: gated is duckdb.sql("select 1 as id") extend {}`,
         );

         const { ModelCompilationError } = await import("../../src/errors");
         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            await expect(
               packageFromFolder({
                  environmentName: "env",
                  packageName: "pkg",
                  packagePath: tempDir,
                  connections: malloyConfig,
               }),
            ).rejects.toBeInstanceOf(ModelCompilationError);
         } finally {
            await duckdb.close();
         }
      });

      it("a worker-loaded notebook's gated cell filters by its given, and an ungated cell ignores it", async () => {
         // Here the notebook's model comes from the worker, not a live compile.
         writeManifest();
         fs.writeFileSync(
            path.join(tempDir, "nb.malloynb"),
            `>>>markdown
# Notes
>>>malloy
source: plain is duckdb.sql("select * from (values (1,1),(2,2),(3,2),(4,1)) as t(id, org_id)") extend {
  measure: c is count()
}
run: plain -> { aggregate: c }
>>>malloy
##! experimental.givens

#(secure)
given:
  GROUPS :: number[]

#(access_filter) org_id in $GROUPS
source: gated is duckdb.sql("select * from (values (1,1),(2,2),(3,2),(4,1)) as t(id, org_id)") extend {
  measure: c is count()
}
run: gated -> { aggregate: c }`,
         );

         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            const model = pkg.getModel("nb.malloynb");

            // Each cell's query, run on the notebook's own path.
            const ungated = await model!.runQuery(unrecordedAudit(), {
               query: "run: plain -> { aggregate: c }",
               givens: { GROUPS: [1] },
            });
            expect((ungated.compactResult as { c: number }[])[0].c).toBe(4);

            const gated = await model!.runQuery(unrecordedAudit(), {
               query: "run: gated -> { aggregate: c }",
               givens: { GROUPS: [1] },
            });
            expect((gated.compactResult as { c: number }[])[0].c).toBe(2);
         } finally {
            await duckdb.close();
         }
      });

      it("400s a worker-hydrated notebook cell reading an off-surface gate given", async () => {
         writeOffSurfaceGivenPackage();
         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            const err = await pkg
               .getModel("og_nb.malloynb")!
               .runQuery(unrecordedAudit(), {
                  query: "run: mid_ungated -> { aggregate: c }",
                  givens: { HIDE: "a" },
               })
               .catch((e: unknown) => e);
            expect((err as Error).message).toMatch(/unknown given 'HIDE'/);
         } finally {
            await duckdb.close();
         }
      });

      it("reports a warning for a .malloynb notebook whose source view carries an invalid renderer tag", async () => {
         writeManifest();
         fs.writeFileSync(
            path.join(tempDir, "bad_render.malloynb"),
            `>>>malloy
source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # big_value { sparkline=trend }
  view: card is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`,
         );

         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            expect(pkg.getModelPaths()).toEqual(["bad_render.malloynb"]);
            // The notebook finding rides the package response.
            const responseWarnings = pkg.getPackageMetadata().warnings ?? [];
            expect(
               responseWarnings.some(
                  (w) =>
                     w.model === "bad_render.malloynb" &&
                     w.severity === "error",
               ),
            ).toBe(true);
         } finally {
            await duckdb.close();
         }
      });
   });

   it("splits #(authorize) and #(access_filter) into separate wire fields through the worker", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "split.malloy"),
         `##! experimental.givens

#(secure)
given:
  DENY :: number[]
  ROLE :: string[]

#(access_filter) id in $DENY
#(authorize) 'finance' in $ROLE
source: gated is duckdb.sql("select 1 as id") extend {}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         const model = pkg.getModel("split.malloy");
         const apiModel = (await model!.getModel()) as {
            sources?: {
               name?: string;
               authorize?: string[];
               accessFilter?: string[];
            }[];
         };
         // Each route's own text lands under its OWN wire field — neither
         // leaks into the other, on the worker path exactly as it does
         // in-process (Model.create).
         expect(apiModel.sources?.[0]?.accessFilter).toEqual(["id in $DENY"]);
         expect(apiModel.sources?.[0]?.authorize).toEqual([
            "'finance' in $ROLE",
         ]);
         expect(model!.getAccessFilter("gated")).toEqual(["id in $DENY"]);
         expect(model!.getAuthorize("gated")).toEqual(["'finance' in $ROLE"]);
      } finally {
         await duckdb.close();
      }
   });

   it("rejects a package whose #(authorize) references an unknown given (worker validation)", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "badgate.malloy"),
         `##! experimental.givens

#(secure)
given:
  ROLE :: string

#(authorize) 'x' = $NOPE
source: gated is duckdb.sql("select 1 as id") extend {}`,
      );

      const { ModelCompilationError } = await import("../../src/errors");
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         // Must surface as a 424 ModelCompilationError across the worker
         // boundary, not a generic 500 — the worker serializes it with
         // isCompilationError so the main thread re-wraps it.
         await expect(
            packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            }),
         ).rejects.toBeInstanceOf(ModelCompilationError);
      } finally {
         await duckdb.close();
      }
   });

   // #1241: HIDE is off every entry surface; a gate reads it through the hub's
   // `mid_gated`, and the base's `where:` reads a defaulted same-named given.
   function writeOffSurfaceGivenPackage(): void {
      writeManifest();
      const table = `duckdb.sql("select * from (values ('a'),('b')) as t(val)")`;
      fs.writeFileSync(
         path.join(tempDir, "og_base.malloy"),
         `##! experimental.givens

#(secure)
given:
  HIDE :: string is 'none'

source: ungated_deep is ${table} extend {
  where: val != $HIDE
  measure: c is count()
}
`,
      );
      fs.writeFileSync(
         path.join(tempDir, "og_gate.malloy"),
         `##! experimental.givens

#(secure)
given:
  HIDE :: string

#(access_filter) val = $HIDE
source: deep_gated is ${table} extend {
  measure: c is count()
}
`,
      );
      fs.writeFileSync(
         path.join(tempDir, "og_hub.malloy"),
         `import { ungated_deep } from "og_base.malloy"
import "og_gate.malloy"

source: mid_ungated is ungated_deep extend {}
source: mid_gated is deep_gated extend {}
`,
      );
      fs.writeFileSync(
         path.join(tempDir, "og_entry.malloy"),
         `import "og_hub.malloy"
`,
      );
      fs.writeFileSync(
         path.join(tempDir, "og_nb.malloynb"),
         `>>>malloy
import "og_hub.malloy"
run: mid_ungated -> { aggregate: c }`,
      );
   }

   it("400s a query reading an off-surface gate given instead of binding its default", async () => {
      writeOffSurfaceGivenPackage();
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         const err = await pkg
            .getModel("og_entry.malloy")!
            .runQuery(unrecordedAudit(), {
               query: "run: mid_ungated -> { aggregate: c }",
               givens: { HIDE: "a" },
            })
            .catch((e: unknown) => e);
         expect((err as Error).message).toMatch(/unknown given 'HIDE'/);
      } finally {
         await duckdb.close();
      }
   });

   it("reports a warning for a package whose view carries an invalid renderer tag", async () => {
      writeManifest();
      // `# big_value { sparkline=... }` is a child-only renderer config placed on
      // the view itself, with no activating big_value. The renderer declines to
      // match it. Render-tag validation runs on the main thread after the worker
      // hydrates the model. The misconfiguration is logged as a warning naming
      // the offending view; it does not fail the package load.
      fs.writeFileSync(
         path.join(tempDir, "bad_render.malloy"),
         `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # big_value { sparkline=trend }
  view: card is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(pkg.getModelPaths()).toEqual(["bad_render.malloy"]);
         // The finding rides the package response (non-fatal) so the
         // control plane / UI can surface it without scraping logs.
         const responseWarnings = pkg.getPackageMetadata().warnings ?? [];
         expect(
            responseWarnings.some(
               (w) =>
                  w.model === "bad_render.malloy" &&
                  w.subject === "nums -> card" &&
                  w.severity === "error",
            ),
         ).toBe(true);
      } finally {
         await duckdb.close();
      }
   });

   it("loads a package whose view renderer tags are valid", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "good_render.malloy"),
         `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # bar_chart
  view: chart is { group_by: a; aggregate: total }
}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(pkg.getModelPaths()).toEqual(["good_render.malloy"]);
         // A clean package omits the warnings field entirely.
         expect(pkg.getPackageMetadata().warnings).toBeUndefined();
      } finally {
         await duckdb.close();
      }
   });

   it("validates render tags from results the worker prepared, without compiling on the main thread", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "render.malloy"),
         `source: cards is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # big_value { sparkline=trend }
  view: card is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`,
      );

      const { Model } = await import("../../src/service/package/model");
      const prepareSpy = spyOn(
         Model.prototype as unknown as {
            prepareRenderTagTargets: () => Promise<unknown[]>;
         },
         "prepareRenderTagTargets",
      );
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(
            (pkg.getPackageMetadata().warnings ?? []).some(
               (w) => w.subject === "cards -> card" && w.severity === "error",
            ),
         ).toBe(true);
         expect(prepareSpy).not.toHaveBeenCalled();
      } finally {
         prepareSpy.mockRestore();
         await duckdb.close();
      }
   });

   it("prepares on the main thread only the render-tag targets after the worker's last result", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "render.malloy"),
         `source: cards is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # bar_chart
  view: fine is { group_by: a; aggregate: total }
  # big_value { sparkline=trend }
  view: card is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`,
      );

      // As when the worker's soft deadline passes after the first target.
      const loadPackage = workers.pool.loadPackage.bind(workers.pool);
      const spy = spyOn(workers.pool, "loadPackage").mockImplementation(
         async (request) => {
            const outcome = await loadPackage(request);
            return {
               ...outcome,
               models: outcome.models.map((model) => ({
                  ...model,
                  renderTagResults: model.renderTagResults?.slice(0, 1),
               })),
            };
         },
      );
      const { Model } = await import("../../src/service/package/model");
      const prepareSpy = spyOn(
         Model.prototype as unknown as {
            prepareRenderTagTargets: (
               mm: unknown,
               targets: { label: string }[],
            ) => Promise<unknown[]>;
         },
         "prepareRenderTagTargets",
      );
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(
            (pkg.getPackageMetadata().warnings ?? []).some(
               (w) => w.subject === "cards -> card" && w.severity === "error",
            ),
         ).toBe(true);
         expect(
            prepareSpy.mock.calls.map(([, targets]) =>
               targets.map((t) => t.label),
            ),
         ).toEqual([["cards -> card"]]);
      } finally {
         spy.mockRestore();
         prepareSpy.mockRestore();
         await duckdb.close();
      }
   });

   it("judges render tags once per prepared content: a hit on the same, a miss on changed text or schema", async () => {
      writeManifest();
      const { renderTagFindingsCache } = await import(
         "../../src/service/model/render_tag_findings_cache"
      );
      const validator = await import("@malloydata/render-validator");
      const validate = spyOn(validator, "validateRenderTags");
      const model = (sparkline: string) =>
         `source: cached is duckdb.table('cached.csv') extend {
  measure: total is a.sum()
  # big_value { sparkline=${sparkline} }
  view: card is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`;
      fs.writeFileSync(path.join(tempDir, "cached.csv"), "a,b\n1,2\n");
      fs.writeFileSync(path.join(tempDir, "cached.malloy"), model("trend"));
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      const load = async () => {
         validate.mockClear();
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         return {
            calls: validate.mock.calls.length,
            warnings: pkg.getPackageMetadata().warnings ?? [],
         };
      };
      try {
         renderTagFindingsCache.clear();
         const first = await load();
         expect(first.calls).toBe(1);
         expect(
            first.warnings.some(
               (w) => w.subject === "cached -> card" && w.severity === "error",
            ),
         ).toBe(true);

         // The same content: the findings come from the cache, unchanged.
         const again = await load();
         expect(again.calls).toBe(0);
         expect(again.warnings).toEqual(first.warnings);

         // Changed model text: judged afresh.
         fs.writeFileSync(path.join(tempDir, "cached.malloy"), model("other"));
         expect((await load()).calls).toBe(1);

         // The same text over a table whose schema changed: judged afresh,
         // which a key on model text alone would miss.
         fs.writeFileSync(path.join(tempDir, "cached.csv"), "a,b\n1.5,2\n");
         fs.writeFileSync(path.join(tempDir, "cached.malloy"), model("trend"));
         expect((await load()).calls).toBe(1);
         expect((await load()).calls).toBe(0);
      } finally {
         validate.mockRestore();
         await duckdb.close();
      }
   });

   it("reads a model's report facts once while validating its render tags, not once per target", async () => {
      writeManifest();
      // Ten annotated views: ten render-tag targets in one model.
      const views = Array.from(
         { length: 10 },
         (_, i) =>
            `  # bar_chart\n  view: v${i} is { group_by: a; aggregate: total }`,
      ).join("\n");
      fs.writeFileSync(
         path.join(tempDir, "many.malloy"),
         `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {\n  measure: total is a.sum()\n${views}\n}\n`,
      );
      const { Model } = await import("../../src/service/package/model");
      const factsSpy = spyOn(
         Model.prototype as unknown as { getReportModelFacts: () => unknown },
         "getReportModelFacts",
      );
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         // Each read walks the whole model. Once per target, the check held
         // the event loop for the targets times the model's size.
         expect(factsSpy.mock.calls.length).toBeLessThan(10);
      } finally {
         factsSpy.mockRestore();
         await duckdb.close();
      }
   });

   it("reports a warning for a backtick-quoted (hyphenated) source with a bad view render tag", async () => {
      writeManifest();
      // A source whose name needs Malloy backtick-quoting (here, a hyphen). The
      // validation target must quote the identifier; otherwise `run: bad-source
      // -> card` fails to lex, loadQuery throws, the catch swallows it, and the
      // misconfigured view is silently skipped -- which would defeat the feature
      // for any quote-needing name (the repo already has such a source,
      // `gated-source`, in tests/component/authorize/lock_enforcement.component.spec.ts).
      fs.writeFileSync(
         path.join(tempDir, "hyphen_render.malloy"),
         `source: \`bad-source\` is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # big_value { sparkline=trend }
  view: card is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(pkg.getModelPaths()).toEqual(["hyphen_render.malloy"]);
         expect(pkg.getPackageMetadata().warnings).toContainEqual(
            expect.objectContaining({
               model: "hyphen_render.malloy",
               subject: "bad-source -> card",
               severity: "error",
            }),
         );
      } finally {
         await duckdb.close();
      }
   });

   it("reports a warning for a source name containing an escaped backtick with a bad view render tag", async () => {
      writeManifest();
      // Source name with a literal backtick (written escaped in Malloy as
      // `wei\`rd`). The validation target must re-escape it; a bare wrap would
      // produce `run: `wei`rd` -> ...`, where the embedded backtick closes the
      // quote early, fails to lex, and the bad view is silently skipped. Mirrors
      // malloy's own identifierCode escaping.
      fs.writeFileSync(
         path.join(tempDir, "backtick_render.malloy"),
         `source: \`wei\\\`rd\` is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # big_value { sparkline=trend }
  view: card is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(pkg.getModelPaths()).toEqual(["backtick_render.malloy"]);
         expect(pkg.getPackageMetadata().warnings).toContainEqual(
            expect.objectContaining({
               model: "backtick_render.malloy",
               subject: "wei`rd -> card",
               severity: "error",
            }),
         );
      } finally {
         await duckdb.close();
      }
   });

   it("re-validates renderer tags on load and recompile, reporting a warning for a model that develops a bad tag", async () => {
      writeManifest();
      // Start valid so Package.create succeeds.
      fs.writeFileSync(
         path.join(tempDir, "m.malloy"),
         `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # bar_chart
  view: chart is { group_by: a; aggregate: total }
}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(pkg.getModel("m.malloy")).toBeDefined();
         expect(pkg.getPackageMetadata().warnings ?? []).toEqual([]);

         // The model now develops a misconfigured render tag. Reload re-validates
         // (not just Package.create) and logs a warning for it, without aborting
         // the reload or failing the model.
         fs.writeFileSync(
            path.join(tempDir, "m.malloy"),
            `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # big_value { sparkline=trend }
  view: card is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`,
         );
         // The reload that serves the edit loads it.
         const edited = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         const flagged = (p: Package) =>
            (p.getPackageMetadata().warnings ?? []).some(
               (w) =>
                  w.model === "m.malloy" &&
                  w.subject === "nums -> card" &&
                  w.severity === "error",
            );
         expect(flagged(edited)).toBe(true);

         // A recompile of that text (a bind's) rebuilds them at its own call
         // site. Assert `subject` as well as `model`, so a wrong value in the
         // field the rename is about fails.
         expect(await edited.reloadAllModels({})).toBe(true);
         const reloaded = edited.getModel("m.malloy");
         expect(reloaded).toBeDefined();
         await expect(reloaded!.getModel()).resolves.toBeDefined();
         expect(flagged(edited)).toBe(true);
      } finally {
         await duckdb.close();
      }
   });

   it("clears render-tag warnings on the load of a fixed tag (bad -> clean)", async () => {
      writeManifest();
      // Start BAD so the package loads with a warning.
      fs.writeFileSync(
         path.join(tempDir, "m.malloy"),
         `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # big_value { sparkline=trend }
  view: card is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(
            (pkg.getPackageMetadata().warnings ?? []).some(
               (w) => w.model === "m.malloy",
            ),
         ).toBe(true);

         // Fix the tag, then reload: renderTagWarnings is rebuilt from scratch,
         // so the stale finding must disappear (field omitted when empty).
         fs.writeFileSync(
            path.join(tempDir, "m.malloy"),
            `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # bar_chart
  view: chart is { group_by: a; aggregate: total }
}`,
         );
         const fixed = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(fixed.getPackageMetadata().warnings).toBeUndefined();
      } finally {
         await duckdb.close();
      }
   });

   it("aggregates render-tag warnings from multiple models, each tagged with its own path", async () => {
      writeManifest();
      const badModel = (view: string) =>
         `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
  # big_value { sparkline=trend }
  view: ${view} is {
    aggregate: total
    nest:
      # line_chart { size=spark }
      trend is { group_by: a; aggregate: total }
  }
}`;
      fs.writeFileSync(path.join(tempDir, "a.malloy"), badModel("card_a"));
      fs.writeFileSync(path.join(tempDir, "b.malloy"), badModel("card_b"));

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         const responseWarnings = pkg.getPackageMetadata().warnings ?? [];
         const models = new Set(responseWarnings.map((w) => w.model));
         expect(models.has("a.malloy")).toBe(true);
         expect(models.has("b.malloy")).toBe(true);
         expect(models.size).toBe(2);
         // The message field is carried through, not just model/subject/severity.
         expect(
            responseWarnings.every((w) => (w.message ?? "").length > 0),
         ).toBe(true);
      } finally {
         await duckdb.close();
      }
   });

   // An unusable publisher.json is read inside the worker, and crosses the pool
   // boundary. Anything the pool does not recognize is rewrapped as a 503
   // "worker pool unavailable", which a caller logs as a server outage. A bad
   // manifest is the author's mistake, so it must arrive as a 424 carrying the
   // manifest's own message.
   it.each([
      [
         "an unknown scope",
         JSON.stringify({ name: "pkg", scope: "shared" }),
         /Invalid "scope"/,
      ],
      [
         "two scope homes that disagree",
         JSON.stringify({
            name: "pkg",
            scope: "version",
            materialization: { scope: "package" },
         }),
         /Conflicting "scope"/,
      ],
      [
         "a JSON syntax error",
         `{ "name": "pkg", }`,
         /Invalid publisher\.json: it is not valid JSON/,
      ],
      [
         "JSON that is not an object",
         `["pkg"]`,
         // The kind of value, never the value: the file is not quoted.
         /Invalid publisher\.json: expected a JSON object, got an array\./,
      ],
      [
         "an unknown retrieval key",
         JSON.stringify({ name: "pkg", retrieval: { rephrase: true } }),
         /retrieval: unknown key 'rephrase'\. Valid keys: sourceSummary, prompts, fcj\./,
      ],
      [
         "an invalid retrieval.fcj.valueCap",
         JSON.stringify({
            name: "pkg",
            retrieval: { fcj: { valueCap: 0 } },
         }),
         /retrieval\.fcj\.valueCap: expected an integer from 1 to 1000000/,
      ],
      [
         "an invalid retrieval.sourceSummary.enabled",
         JSON.stringify({
            name: "pkg",
            retrieval: { sourceSummary: { enabled: "yes" } },
         }),
         /retrieval\.sourceSummary\.enabled: expected "auto", true or false/,
      ],
      [
         "a retrieval prompt path that climbs out of the package",
         JSON.stringify({
            name: "pkg",
            retrieval: { prompts: { judge: "../p.md" } },
         }),
         /resolves outside the package directory/,
      ],
   ])(
      "answers %s in publisher.json with a 424, not a 503",
      async (_label, manifest, message) => {
         fs.writeFileSync(path.join(tempDir, "publisher.json"), manifest);
         fs.writeFileSync(
            path.join(tempDir, "trivial.malloy"),
            `source: nums is duckdb.sql("select 1 as a")`,
         );

         const { PackageManifestError, internalErrorToHttpError } =
            await import("../../src/errors");
         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const error = await packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            }).then(
               () => undefined,
               (e: Error) => e,
            );
            expect(error).toBeInstanceOf(PackageManifestError);
            const http = internalErrorToHttpError(error!);
            expect(http.status).toBe(424);
            expect(http.json.message).toMatch(message);
            expect(http.json.message).not.toMatch(/worker pool/);
         } finally {
            await duckdb.close();
         }
      },
   );

   it("reads the retrieval block, prompt file included, at load and again on reload", async () => {
      fs.mkdirSync(path.join(tempDir, "prompts"));
      fs.writeFileSync(path.join(tempDir, "prompts", "j.md"), "first prompt");
      fs.writeFileSync(
         path.join(tempDir, "publisher.json"),
         JSON.stringify({
            name: "pkg",
            retrieval: {
               fcj: { valueCap: 50 },
               prompts: { judge: "prompts/j.md" },
            },
         }),
      );
      fs.writeFileSync(
         path.join(tempDir, "trivial.malloy"),
         `source: nums is duckdb.sql("select 1 as a")`,
      );
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         const settings = pkg.getRetrievalSettings();
         expect(settings.fcj?.valueCap).toBe(50);
         expect(settings.prompts.judge?.text).toBe("first prompt");

         // A package with no block takes the defaults.
         fs.writeFileSync(
            path.join(tempDir, "publisher.json"),
            JSON.stringify({ name: "pkg" }),
         );
         const plain = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(plain.getRetrievalSettings()).toEqual({ prompts: {} });
      } finally {
         await duckdb.close();
      }
   });

   it("loads a package whose publisher.json still sets the keys of the removed search, and warns about each", async () => {
      fs.writeFileSync(
         path.join(tempDir, "publisher.json"),
         JSON.stringify({
            name: "pkg",
            retrieval: {
               representation: "facets",
               keyphrases: "never",
               refine: { enabled: true, minLevel: "HIGH" },
               rerank: { topSources: 3 },
               sourceMatch: { enabled: false },
               // No such file: a prompt of a removed step is never read.
               prompts: { refine: "prompts/refine.md" },
               fcj: { valueCap: 50, perTarget: 50 },
            },
         }),
      );
      fs.writeFileSync(
         path.join(tempDir, "trivial.malloy"),
         `source: nums is duckdb.sql("select 1 as a")`,
      );
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         // The settings that still work are read; the rest are not in them.
         expect(pkg.getRetrievalSettings()).toEqual({
            fcj: expect.objectContaining({ valueCap: 50 }),
            prompts: {},
         });
         const messages = (pkg.getPackageMetadata().warnings ?? []).map(
            (w) => w.message,
         );
         for (const key of [
            "retrieval.representation",
            "retrieval.keyphrases",
            "retrieval.refine",
            "retrieval.rerank",
            "retrieval.sourceMatch",
            "retrieval.prompts.refine",
            "retrieval.fcj.perTarget",
         ]) {
            const mine = messages.filter((m) =>
               m?.startsWith(`publisher.json ${key} no longer does anything`),
            );
            expect(mine).toHaveLength(1);
         }
      } finally {
         await duckdb.close();
      }
   });

   it(
      "derives the build plan in the worker, identical to the main-thread computation",
      async () => {
         writeManifest();
         fs.writeFileSync(
            path.join(tempDir, "base.malloy"),
            `##! experimental.persistence
##! experimental.givens

#(secure)
given:
  ORG :: number

source: base is duckdb.sql("select 1 as org_id, 10 as amount, 'A' as category")
`,
         );
         fs.writeFileSync(
            path.join(tempDir, "tiles.malloy"),
            `##! experimental.persistence
##! experimental.givens

import "base.malloy"

#(materialize) name="by_category"
source: by_category is base -> { group_by: category; aggregate: total is amount.sum() }

#(materialize) name="stored"
source: stored is base -> { where: org_id = $ORG; group_by: org_id; aggregate: n is count() }

#(access_filter) org_id = $ORG
#(materialize) name="gated"
source: gated is base -> { select: org_id } extend {}
`,
         );
         fs.writeFileSync(
            path.join(tempDir, "rollup.malloy"),
            `##! experimental { persistence composite_sources }

source: orders is duckdb.sql("""
  SELECT 1 AS order_id, 10 AS amount, 'A' AS category
""") extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
         );

         const outcomes: Awaited<ReturnType<PackageLoadPool["loadPackage"]>>[] =
            [];
         const loadPackage = workers.pool.loadPackage.bind(workers.pool);
         const spy = spyOn(workers.pool, "loadPackage").mockImplementation(
            async (request) => {
               const outcome = await loadPackage(request);
               outcomes.push(outcome);
               return outcome;
            },
         );
         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            spy.mockRestore();

            expect(outcomes).toHaveLength(1);
            const workerPlan = outcomes[0].buildPlan;
            if (!workerPlan?.ok) {
               throw new Error(
                  `worker returned no build plan: ${JSON.stringify(workerPlan)}`,
               );
            }
            // The package serves the worker's plan rather than compiling its own.
            expect(pkg.getBuildPlan({ mechanism: "stored" })).toEqual(
               workerPlan.packagePlan.plan ?? null,
            );

            const { computePackageBuildPlan } = await import(
               "../../src/service/materialization/plan/build_plan_compile"
            );
            const mainThread = await computePackageBuildPlan(pkg);
            expect(workerPlan.packagePlan).toEqual(mainThread);
            // The fixture reaches every part of the plan, so equality above is
            // not equality of empty results.
            expect(
               Object.values(mainThread.plan?.sources ?? {})
                  .map((source) => `${source.origin}:${source.name}`)
                  .sort(),
            ).toEqual([
               "materialize:by_category",
               "materialize:gated",
               // The rollup leg's name for the v1 rollup (the v1 cutover, G4).
               "rollup:orders__rollup__category__81e09214",
            ]);
            // `stored`'s query reads a given: the worker refuses it as the
            // main thread does.
            expect(
               Object.values(mainThread.plan?.refusedSources ?? {})
                  .filter((source) => source.name === "stored")
                  .map((source) => source.reason),
            ).toEqual(["reads_given"]);

            // A plan the worker left at its soft deadline is derived here, and
            // it is the same plan.
            const leftToMainThread = spyOn(
               workers.pool,
               "loadPackage",
            ).mockImplementation(async (request) => ({
               ...(await loadPackage(request)),
               buildPlan: undefined,
            }));
            const durations = spyOn(
               materializationMetrics,
               "recordBuildPlanComputeDuration",
            );
            try {
               const derivedHere = await packageFromFolder({
                  environmentName: "env",
                  packageName: "pkg",
                  packagePath: tempDir,
                  connections: malloyConfig,
               });
               expect(
                  derivedHere.getBuildPlan({ mechanism: "stored" }),
               ).toEqual(workerPlan.packagePlan.plan ?? null);
               expect(durations.mock.calls.map((call) => call[1])).toEqual([
                  "main_thread",
               ]);
            } finally {
               leftToMainThread.mockRestore();
               durations.mockRestore();
            }
         } finally {
            spy.mockRestore();
            await duckdb.close();
         }
      },
      { timeout: 60000 },
   );

   it("reports the connection digests a failed plan skipped", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "plain.malloy"),
         `source: nums is duckdb.sql("select 1 as a")\n`,
      );
      const loadPackage = workers.pool.loadPackage.bind(workers.pool);
      const spy = spyOn(workers.pool, "loadPackage").mockImplementation(
         async (request) => ({
            ...(await loadPackage(request)),
            buildPlan: {
               ok: false,
               error: "the derivation failed",
               durationMs: 1,
               diagnostics: [
                  {
                     code: "connection_digest_skipped",
                     level: "warn",
                     message:
                        "Skipping connection digest; connection did not resolve",
                     fields: { connectionName: "gone" },
                  },
               ],
               eligibilityRefused: {},
            },
         }),
      );
      const warnSpy = spyOn(logger, "warn");
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         expect(warnSpy.mock.calls as unknown[][]).toContainEqual([
            "Skipping connection digest; connection did not resolve",
            { packageName: "pkg", connectionName: "gone" },
         ]);
      } finally {
         spy.mockRestore();
         warnSpy.mockRestore();
         await duckdb.close();
      }
   });

   it(
      "answers a later load's schema requests from the worker cache, within an environment only",
      async () => {
         const token = `t${Date.now()}${Math.floor(Math.random() * 1e6)}`;
         writeManifest();
         for (const name of ["one", "two"]) {
            fs.writeFileSync(
               path.join(tempDir, `${name}.malloy`),
               `source: from_table is warehouse.table('${token}')
source: from_sql is warehouse.sql("select 1 as ${token}")
`,
            );
         }

         const timings: {
            schemaFetchCount: number;
            schemaCacheHits?: number;
         }[] = [];
         const loadPackage = workers.pool.loadPackage.bind(workers.pool);
         const spy = spyOn(workers.pool, "loadPackage").mockImplementation(
            async (request) => {
               const outcome = await loadPackage(request);
               timings.push(outcome.timings);
               return outcome;
            },
         );
         // Not `duckdb`: a package resolves that name to its own in-memory
         // database, and every other name through the environment, which is
         // where a warehouse connection and its schemas live.
         const { MalloyConfig, FixedConnectionMap } = await import(
            "@malloydata/malloy"
         );
         const { DuckDBConnection } = await import("@malloydata/db-duckdb");
         const duckdb = new DuckDBConnection("warehouse", ":memory:");
         const malloyConfig = new MalloyConfig({ connections: {} });
         malloyConfig.wrapConnections(
            () =>
               new FixedConnectionMap(
                  new Map([["warehouse", duckdb]]),
                  "warehouse",
               ),
         );
         try {
            await duckdb.runSQL(`create table ${token} as select 1 as a`);
            await packageFromFolder({
               environmentName: `${token}-a`,
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            await packageFromFolder({
               environmentName: `${token}-a`,
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            await packageFromFolder({
               environmentName: `${token}-b`,
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            // A connection edit swaps in a new instance with the same name and
            // configuration, so the same digest; Malloy's schema cache on the
            // old instance is gone, and the worker's entries must go with it.
            const edited = new DuckDBConnection("warehouse", ":memory:");
            await edited.runSQL(
               `create table if not exists ${token} as select 1 as a`,
            );
            const editedConfig = new MalloyConfig({ connections: {} });
            editedConfig.wrapConnections(
               () =>
                  new FixedConnectionMap(
                     new Map([["warehouse", edited]]),
                     "warehouse",
                  ),
            );
            try {
               await packageFromFolder({
                  environmentName: `${token}-a`,
                  packageName: "pkg",
                  packagePath: tempDir,
                  connections: editedConfig,
               });
            } finally {
               await edited.close();
            }

            const [first, second, otherEnvironment, afterEdit] = timings;
            // Two models ask for the same table and the same SQL; the first
            // load fetches each once and answers the other request from the
            // fetch already under way.
            expect(first.schemaFetchCount).toBe(2);
            expect(first.schemaCacheHits).toBe(2);
            expect(second.schemaFetchCount).toBe(0);
            expect(second.schemaCacheHits).toBe(4);
            // Another environment's connection of the same name and digest
            // fetches for itself.
            expect(otherEnvironment.schemaFetchCount).toBe(2);
            expect(afterEdit.schemaFetchCount).toBe(2);
         } finally {
            spy.mockRestore();
            await duckdb.close();
         }
      },
      { timeout: 60000 },
   );

   /** A `warehouse` connection over an in-memory DuckDB, as an environment's. */
   async function warehouseConfig() {
      const { MalloyConfig, FixedConnectionMap } = await import(
         "@malloydata/malloy"
      );
      const { DuckDBConnection } = await import("@malloydata/db-duckdb");
      const duckdb = new DuckDBConnection("warehouse", ":memory:");
      const malloyConfig = new MalloyConfig({ connections: {} });
      malloyConfig.wrapConnections(
         () =>
            new FixedConnectionMap(
               new Map([["warehouse", duckdb]]),
               "warehouse",
            ),
      );
      return { malloyConfig, duckdb };
   }

   /** The served columns of `source` in each of the package's models. */
   function columns(pkg: Package, source: string): string[][] {
      return pkg.getModelPaths().map((modelPath) => {
         const def = pkg.getModel(modelPath)?.getModelDef()?.contents[
            source
         ] as { fields?: { name: string }[] } | undefined;
         return (def?.fields ?? []).map((f) => f.name);
      });
   }

   it(
      "refetches each schema once in a refreshing load, and caches what it fetched",
      async () => {
         const token = `t${Date.now()}${Math.floor(Math.random() * 1e6)}`;
         writeManifest();
         for (const name of ["one", "two"]) {
            fs.writeFileSync(
               path.join(tempDir, `${name}.malloy`),
               `source: from_table is warehouse.table('${token}')
source: from_sql is warehouse.sql("select * from ${token}")
`,
            );
         }
         const timings: {
            schemaFetchCount: number;
            schemaCacheHits?: number;
         }[] = [];
         const loadPackage = workers.pool.loadPackage.bind(workers.pool);
         const spy = spyOn(workers.pool, "loadPackage").mockImplementation(
            async (request) => {
               const outcome = await loadPackage(request);
               timings.push(outcome.timings);
               return outcome;
            },
         );
         const { malloyConfig, duckdb } = await warehouseConfig();
         const load = (refreshSchemas: boolean) =>
            packageFromFolder({
               environmentName: token,
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
               refreshSchemas,
            });
         try {
            await duckdb.runSQL(`create table ${token} as select 1 as a`);
            const first = await load(false);
            expect(columns(first, "from_table")).toEqual([["a"], ["a"]]);

            await duckdb.runSQL(`alter table ${token} add column b integer`);
            // A plain load (a watch-mode reload) keeps the cached columns.
            const kept = await load(false);
            expect(columns(kept, "from_table")).toEqual([["a"], ["a"]]);
            expect(columns(kept, "from_sql")).toEqual([["a"], ["a"]]);

            const refreshed = await load(true);
            expect(columns(refreshed, "from_table")).toEqual([
               ["a", "b"],
               ["a", "b"],
            ]);
            expect(columns(refreshed, "from_sql")).toEqual([
               ["a", "b"],
               ["a", "b"],
            ]);

            const after = await load(false);
            expect(columns(after, "from_table")).toEqual([
               ["a", "b"],
               ["a", "b"],
            ]);

            const [, keptTimings, refreshTimings, afterTimings] = timings;
            expect(keptTimings.schemaFetchCount).toBe(0);
            // Two models ask for the table and the SQL; each is refetched
            // once, and the second ask waits on that refetch.
            expect(refreshTimings.schemaFetchCount).toBe(2);
            expect(refreshTimings.schemaCacheHits).toBe(2);
            // The refetched schemas replaced the cached ones.
            expect(afterTimings.schemaFetchCount).toBe(0);
            expect(afterTimings.schemaCacheHits).toBe(4);
         } finally {
            spy.mockRestore();
            await duckdb.close();
         }
      },
      { timeout: 60000 },
   );

   it(
      "refetches a table once for refreshing loads queued behind one worker",
      async () => {
         const token = `t${Date.now()}${Math.floor(Math.random() * 1e6)}`;
         const tables = [0, 1, 2, 3, 4].map((i) => `${token}_${i}`);
         writeManifest();
         fs.writeFileSync(
            path.join(tempDir, "shared.malloy"),
            tables
               .map((t, i) => `source: s${i} is warehouse.table('${t}')`)
               .join("\n") + "\n",
         );
         const { malloyConfig, duckdb } = await warehouseConfig();
         try {
            for (const t of tables) {
               await duckdb.runSQL(`create table ${t} as select 1 as a`);
            }
            // Cached before the storm, as a served package's tables are.
            await packageFromFolder({
               environmentName: token,
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            });
            const reads = spyOn(duckdb, "fetchTableSchema");
            // Three packages reloaded at once; the pool's one worker runs
            // them in turn, and each was requested before the first began.
            const reloaded = await Promise.all(
               ["a", "b", "c"].map((name) =>
                  packageFromFolder({
                     environmentName: token,
                     packageName: name,
                     packagePath: tempDir,
                     connections: malloyConfig,
                     refreshSchemas: true,
                  }),
               ),
            );
            expect(reloaded).toHaveLength(3);
            expect(reads.mock.calls.map((call) => call[1]).sort()).toEqual(
               [...tables].sort(),
            );
            reads.mockRestore();
         } finally {
            await duckdb.close();
         }
      },
      { timeout: 60000 },
   );

   it(
      "has every other worker drop what a refreshing load refetched",
      async () => {
         const token = `t${Date.now()}${Math.floor(Math.random() * 1e6)}`;
         writeManifest();
         fs.writeFileSync(
            path.join(tempDir, "one.malloy"),
            `source: from_table is warehouse.table('${token}')
`,
         );
         const pool = new PackageLoadPool(2);
         await __setPackageLoadPoolForTests(pool);
         const { malloyConfig, duckdb } = await warehouseConfig();
         const load = (refreshSchemas = false) =>
            packageFromFolder({
               environmentName: token,
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
               refreshSchemas,
            });
         const servedBy = (pkgs: Package[]) =>
            pkgs.map((pkg) => columns(pkg, "from_table")[0]);
         try {
            await duckdb.runSQL(`create table ${token} as select 1 as a`);
            // Two loads at once run on both workers, and both cache the table.
            expect(servedBy(await Promise.all([load(), load()]))).toEqual([
               ["a"],
               ["a"],
            ]);
            expect(pool.size).toBe(2);

            await duckdb.runSQL(`alter table ${token} add column b integer`);
            // Runs on one worker; the other is told to drop its entry.
            expect(servedBy([await load(true)])).toEqual([["a", "b"]]);
            // Whichever worker each runs on, neither reads the old columns.
            expect(servedBy(await Promise.all([load(), load()]))).toEqual([
               ["a", "b"],
               ["a", "b"],
            ]);
         } finally {
            await duckdb.close();
            await workers.restore();
            await pool.shutdown();
         }
      },
      { timeout: 60000 },
   );

   it("returns what the worker's plan found with the plan, never logging it there", async () => {
      writeManifest();
      // A malformed `#@ persist` tag is a finding of the worker's plan
      // collection: it comes back with the plan, for this thread to log.
      fs.writeFileSync(
         path.join(tempDir, "malformed.malloy"),
         `##! experimental.persistence
source: base is duckdb.sql("select 1 as a")
#@ persist name="t" (
source: t is base -> { group_by: a }
`,
      );
      const loadPackage = workers.pool.loadPackage.bind(workers.pool);
      const outcomes: Awaited<ReturnType<typeof loadPackage>>[] = [];
      const spy = spyOn(workers.pool, "loadPackage").mockImplementation(
         async (request) => {
            const outcome = await loadPackage(request);
            outcomes.push(outcome);
            return outcome;
         },
      );
      const logSpy = spyOn(logger, "log");
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         // The tag is invalid, so the load fails, and says why.
         await expect(
            packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            }),
         ).rejects.toThrow("[persist-unparseable]");
         expect(
            outcomes.flatMap((o) => o.buildPlan?.diagnostics ?? []),
         ).toContainEqual(
            expect.objectContaining({
               code: "persist_annotation_unparseable",
               message: "Persist annotation issue",
               fields: expect.objectContaining({
                  modelPath: "malformed.malloy",
               }),
            }),
         );
         expect(
            logSpy.mock.calls.some(([entry]) =>
               String(
                  (entry as unknown as { message?: unknown }).message,
               ).startsWith("Persist annotation issue"),
            ),
         ).toBe(false);
      } finally {
         spy.mockRestore();
         logSpy.mockRestore();
         await duckdb.close();
      }
   });

   it("compiles no pre-aggregation companion, in the worker or here", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "orders.malloy"),
         `##! experimental { persistence composite_sources }

source: orders is duckdb.sql("""
  SELECT 1 AS order_id, 10 AS amount, 'A' AS category
""") extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
      );
      const modelRuntime = await import(
         "../../src/service/model/model_runtime"
      );
      const runtimeSpy = spyOn(modelRuntime, "createModelRuntime");
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: tempDir,
            connections: malloyConfig,
         });
         // A v1 rollup is the rollup leg's: no composite companion is
         // compiled in the worker, and none is compiled here in its place.
         expect(runtimeSpy).not.toHaveBeenCalled();
      } finally {
         runtimeSpy.mockRestore();
         await duckdb.close();
      }
   });

   // Swapping the singleton for a pre-shutdown pool also shuts down the
   // shared one (the swap shuts down the outgoing singleton), so the finally
   // block installs a fresh live pool before anything else loads.
   it("rewraps pool-infrastructure failures as ServiceUnavailableError (HTTP 503)", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "trivial.malloy"),
         `source: nums is duckdb.sql("select 1 as a")`,
      );

      const deadPool = new PackageLoadPool(1);
      await deadPool.shutdown();
      await __setPackageLoadPoolForTests(deadPool);

      const { ServiceUnavailableError } = await import("../../src/errors");
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         await expect(
            packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            }),
         ).rejects.toBeInstanceOf(ServiceUnavailableError);
      } finally {
         await duckdb.close();
         // Replace the singleton with a fresh, live pool immediately. The
         // outer afterAll also resets to null, but restoring here ensures the
         // shut-down pool never outlives this test -- otherwise, under serial
         // execution, a later spec file that lazily reuses the singleton via
         // getPackageLoadPool() could observe the dead pool before afterAll
         // runs and fail with "PackageLoadPool is shutting down".
         await workers.restore();
      }
   });
});
