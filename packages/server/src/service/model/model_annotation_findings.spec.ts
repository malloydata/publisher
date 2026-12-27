// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The annotation scan the load worker ships with each model
 * (`SerializedModel.annotationFindings`): the same findings the main thread
 * computed for itself, over the repo's example packages and a package of
 * the annotation specs' fixture notes; and the notes-keyed cache that lets a
 * recompile of unchanged notes skip the scan.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type ModelDef,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { SerializedModel } from "../package/load/protocol";
import {
   duckdbMalloyConfig,
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   annotationNearMisses,
   authoredNotes,
   givenNotes,
} from "./annotation_near_miss";
import type { AnnotationFinding } from "../core/annotations/annotation_reader";
import { Model } from "../package/model";
import {
   annotationFindingsCacheStats,
   atFileLine,
   modelAnnotationFindings,
   type FindingCell,
} from "./model_annotation_findings";
import { ModelPolicy } from "./model_policy";
import { packageFromFolder } from "../package/load_package";

const EXAMPLES = path.resolve(__dirname, "../../../../../examples");

const BASE = `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS amount, 'A' AS category""")
`;

/**
 * Notes from the annotation specs' fixtures, one of each family the scan
 * reports, written where a model compiles them: near misses, bare owned
 * tags, a materialization near miss, a misplaced and an unparseable route,
 * a statement note, a note on a view, and a note in an imported file.
 */
const FIXTURE_FILES: Record<string, string> = {
   "lib.malloy": `${BASE}
source: shared is raw extend {
  #(clasification) "phi.lib"
  dimension: lib_cat is category
}
`,
   "model.malloy": `import "lib.malloy"
#(index)
source: orders is raw extend {
  #(clasification) "phi.x"
  dimension: cat is category
  # doc Revenue, net of refunds
  measure: total is amount.sum()
  # persist name="t"
  measure: c is count()
  #(dbmeta) description="unclosed
  dimension: d2 is 1
  #(markdown) **bold**
  dimension: d4 is 3
  #(Doc) Revenue
  view: by_cat is { group_by: cat }
  #(caries) ["none"]
  dimension:
    d5 is 5
    d6 is 6
}
#(secure)
source: from_lib is shared extend {
  #(docs) Revenue
  dimension: e is 1
}
`,
   "book.malloynb": `>>>markdown
# Orders
>>>malloy
import "lib.malloy"
>>>malloy
#(secure)
source: nb_orders is raw
>>>malloy
source: nb_more is raw extend {
  #(clasification) "phi.nb"
  dimension: nb_cat is category
}
`,
};

/** The scan as the main thread ran it on a model's IR. */
function mainThreadScan(modelDef: ModelDef): AnnotationFinding[] {
   return annotationNearMisses(authoredNotes(modelDef), {
      givens: givenNotes(modelDef),
   });
}

/** A model hydrated from `sm`, as a load hydrates it. */
function hydrate(dir: string, sm: SerializedModel): Model {
   return Model.fromSerialized("pkg", dir, {} as never, sm, {
      policy: ModelPolicy.standalone(),
      skipAuthorizeWarningLog: true,
   });
}

/** What a hydrated model reports, with and without the worker's findings. */
function bothWays(dir: string, sm: SerializedModel) {
   const shipped = hydrate(dir, sm).annotationNearMisses();
   const withoutModel = hydrate(dir, { ...sm, annotationFindings: undefined });
   // The main thread's own scan, placed as it always placed it.
   const cells = (
      withoutModel as unknown as { runnableNotebookCells?: FindingCell[] }
   ).runnableNotebookCells;
   const recomputed = sm.modelDef
      ? mainThreadScan(sm.modelDef as ModelDef).map((f) => atFileLine(f, cells))
      : [];
   return {
      shipped,
      recomputed,
      fallback: withoutModel.annotationNearMisses(),
   };
}

describe("the worker's annotation findings", () => {
   const loads = usePackageLoadPool();
   const dirs: string[] = [];
   const duckdbs: DuckDBConnection[] = [];
   afterAll(async () => {
      for (const dir of dirs) fs.rmSync(dir, { recursive: true, force: true });
      for (const duckdb of duckdbs) await duckdb.close();
   });

   /**
    * The worker's outcome for a load of `packagePath`, as a package load
    * asks for it, with its models even when the gate refuses it (a refused
    * load's result otherwise carries none: load_refusal.ts).
    */
   async function loadInWorker(packagePath: string) {
      const pool = loads.pool;
      const loadPackage = pool.loadPackage.bind(pool);
      let outcome: Awaited<ReturnType<typeof loadPackage>> | undefined;
      pool.loadPackage = async (request) =>
         (outcome = await loadPackage({
            ...request,
            refuseInvalidAnnotations: false,
         }));
      try {
         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         duckdbs.push(duckdb);
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath,
            connections: malloyConfig,
         }).catch(() => undefined);
         await pkg?.releaseConnections();
      } finally {
         pool.loadPackage = loadPackage;
      }
      expect(outcome).toBeDefined();
      return outcome!;
   }

   async function expectParity(packagePath: string): Promise<string[]> {
      const outcome = await loadInWorker(packagePath);
      const codes: string[] = [];
      let compiled = 0;
      for (const sm of outcome.models) {
         expect(sm.compilationError?.message).toBeUndefined();
         if (!sm.modelDef) continue;
         compiled++;
         expect(sm.annotationFindings).toEqual(
            mainThreadScan(sm.modelDef as ModelDef),
         );
         const { shipped, recomputed, fallback } = bothWays(packagePath, sm);
         expect(shipped).toEqual(recomputed);
         expect(fallback).toEqual(recomputed);
         codes.push(...shipped.map((f) => `${sm.modelPath}:${f.code}`));
      }
      expect(compiled).toBeGreaterThan(0);
      return codes;
   }

   for (const example of [
      "storefront",
      "governed-analytics",
      "html-data-app",
      "clinical-records",
   ]) {
      it(
         `match the main thread's scan on examples/${example}`,
         async () => {
            const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ann-parity-"));
            dirs.push(dir);
            fs.cpSync(path.join(EXAMPLES, example), dir, { recursive: true });
            await expectParity(dir);
         },
         { timeout: 60000 },
      );
   }

   it(
      "match the main thread's scan on the annotation fixtures, a notebook's placed at its cell",
      async () => {
         const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ann-parity-"));
         dirs.push(dir);
         writePackageFiles(dir, FIXTURE_FILES, {
            manifest: { name: "pkg", description: "fixture" },
         });
         const codes = await expectParity(dir);
         // The fixture exercises every family it was written for.
         expect([...new Set(codes)].sort()).toEqual(
            [
               "book.malloynb:annotation-near-miss",
               "book.malloynb:secure-invalid",
               "lib.malloy:annotation-near-miss",
               "model.malloy:annotation-near-miss",
               "model.malloy:dbmeta-unparseable",
               "model.malloy:doc-invalid",
               "model.malloy:index-invalid",
               "model.malloy:markdown-invalid",
               "model.malloy:materialization-near-miss",
               "model.malloy:secure-invalid",
            ].sort(),
         );
         // The notebook's finding is at its line in the file, not its cell's.
         const outcome = await loadInWorker(dir);
         const book = outcome.models.find(
            (m) => m.modelPath === "book.malloynb",
         )!;
         const secure = hydrate(dir, book)
            .annotationNearMisses()
            .find((f) => f.code === "secure-invalid");
         expect(secure?.at?.range.start.line).toBe(5);
      },
      { timeout: 60000 },
   );
});

describe("modelAnnotationFindings' cache", () => {
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   afterAll(() => duckdb.close());

   /** A fresh compile of `files`, as each load or reload compiles. */
   async function compile(files: Record<string, string>): Promise<ModelDef> {
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(
            new Map(
               Object.entries(files).map(([name, text]) => [
                  testFileURL("pkg", name),
                  text,
               ]),
            ),
         ),
         connections: new FixedConnectionMap(
            new Map([["duckdb", duckdb]]),
            "duckdb",
         ),
      });
      const model = await runtime
         .loadModel(new URL(testFileURL("pkg", "model.malloy")))
         .getModel();
      return model._modelDef;
   }

   /** The cache's counts across `run`. */
   async function counted(run: () => Promise<unknown>) {
      const { hits, misses } = annotationFindingsCacheStats;
      await run();
      return {
         hits: annotationFindingsCacheStats.hits - hits,
         misses: annotationFindingsCacheStats.misses - misses,
      };
   }

   const LIB = `${BASE}
source: base is raw extend {
  measure: amt is amount.sum()
}
`;
   const MODEL = `import "lib.malloy"
source: orders is base extend {
  #(clasification) "phi.x"
  dimension: cat is category
}
#(secure)
source: bad is base
`;

   it("answers a recompile of unchanged files from the cache, with the same findings", async () => {
      const first = await compile({ "lib.malloy": LIB, "model.malloy": MODEL });
      const firstFindings = modelAnnotationFindings(first);
      const second = await compile({
         "lib.malloy": LIB,
         "model.malloy": MODEL,
      });
      expect(second).not.toBe(first);
      let secondFindings: readonly AnnotationFinding[] = [];
      const counts = await counted(async () => {
         secondFindings = modelAnnotationFindings(second);
      });
      expect(counts).toEqual({ hits: 1, misses: 0 });
      expect(secondFindings).toEqual(mainThreadScan(second));
      expect(secondFindings).toEqual(firstFindings);
      // The same IR asked again is not scanned or looked up again.
      expect(
         await counted(async () => modelAnnotationFindings(second)),
      ).toEqual({ hits: 0, misses: 0 });
   });

   it("keeps a notebook's scan apart from a .malloy file's of the same IR", async () => {
      const ir = await compile({
         "lib.malloy": LIB,
         "model.malloy": `import "lib.malloy"
source: rolled is base extend {
  #(rollup) grain=["category"] bogus=1
  measure: total is amount.sum()
}
`,
      });
      const codes = (findings: readonly AnnotationFinding[]) =>
         findings.map((f) => f.code);
      // The .malloy check first: its planner reads the key, not the scan.
      expect(codes(modelAnnotationFindings(ir))).not.toContain(
         "rollup-unknown-key",
      );
      expect(codes(modelAnnotationFindings(ir, { notebook: true }))).toContain(
         "rollup-unknown-key",
      );
      expect(codes(modelAnnotationFindings(ir))).not.toContain(
         "rollup-unknown-key",
      );
   });

   it("scans a changed file again", async () => {
      modelAnnotationFindings(
         await compile({ "lib.malloy": LIB, "model.malloy": MODEL }),
      );
      const changed = await compile({
         "lib.malloy": LIB,
         "model.malloy": MODEL.replace("#(secure)\n", "#(docs) Bad\n"),
      });
      let findings: readonly AnnotationFinding[] = [];
      const counts = await counted(async () => {
         findings = modelAnnotationFindings(changed);
      });
      expect(counts).toEqual({ hits: 0, misses: 1 });
      expect(findings).toEqual(mainThreadScan(changed));
      expect(findings.map((f) => f.code)).not.toContain("secure-invalid");
   });

   it("scans again when an import changes what the file's notes are on", async () => {
      // A note before `public: *` applies to every field the import gives
      // the source, with the model's text unchanged.
      const model = `##! experimental { access_modifiers }
import "lib.malloy"
source: picked is base include {
  #(classification) "none"
  public: *
}
`;
      const withoutExtra = `${BASE}
source: base is raw
`;
      const withExtra = `${BASE}
source: base is raw extend { dimension: extra is 1 }
`;
      const before = await compile({
         "lib.malloy": withoutExtra,
         "model.malloy": model,
      });
      const beforeFindings = modelAnnotationFindings(before);
      const after = await compile({
         "lib.malloy": withExtra,
         "model.malloy": model,
      });
      let afterFindings: readonly AnnotationFinding[] = [];
      const counts = await counted(async () => {
         afterFindings = modelAnnotationFindings(after);
      });
      expect(counts).toEqual({ hits: 0, misses: 1 });
      expect(afterFindings).toEqual(mainThreadScan(after));
      expect(afterFindings).not.toEqual(beforeFindings);
      expect(afterFindings.map((f) => f.message)).toEqual([
         '`#(classification) "none"` before `public:` applies to all 3 fields it names (amount, category, extra)',
      ]);
   });
});
