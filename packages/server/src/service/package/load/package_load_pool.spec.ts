// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Unit + light integration tests for the PackageLoadPool.
 *
 * The pool runs real `worker_threads` workers under the hood. These
 * tests intentionally exercise that path so we catch regressions in
 * RPC routing, queueing, lifecycle, and error propagation that
 * wouldn't surface in a pure mock.
 *
 * Pool reuse strategy
 * -------------------
 * The "real worker" tests share a single `PackageLoadPool` across
 * cases via Bun's `beforeAll`/`afterAll`. The worker itself owns no
 * native handles (all duckdb work runs on the main thread); we still
 * share to keep per-test overhead low and to match the production
 * deployment, where the pool spawns workers up-front and reuses them.
 */
import { backgroundWorkInFlight } from "../../core/background_work";
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import type { Worker } from "node:worker_threads";
import {
   DEFAULT_PACKAGE_LOAD_SCHEMA_CACHE_BYTES,
   PackageLoadPool,
   REFUSED_READ_RETRY,
   type RefusedReadRetry,
   __setPackageLoadPoolForTests,
   getPackageLoadSchemaCacheBytes,
   getPackageLoadWorkerCount,
   handleWorkerLog,
   jobCutoffOf,
} from "./package_load_pool";
import { PACKAGE_LOAD_PROTOCOL_VERSION } from "./protocol";
import { observeUnreturnedPlanFindings } from "../../materialization/domain/unreturned_plan_findings";
import { PackageLoadProtocolError } from "./protocol_decode";
import { failsFirstStartMarker } from "./test_fixtures/fails_first_start_marker";
import {
   DatabaseBusyError,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   DuckLakeCatalogUnavailableError,
   internalErrorToHttpError,
   PackageLoadTimeoutError,
} from "../../../errors";
import { packageLoadFailureStatus } from "../package";
import { loadOutcomeOrThrow } from "../package_load_gates";
import { withPackageLoadDeadline } from "../../sessions/package_load_deadline";
import { currentSessionScope, waitDeadlineOf } from "../../sessions/scope";
import { memoryDuckdbConfig } from "../../../test_helpers/memory_duckdb";
import {
   installSettings,
   withSettings,
} from "../../../test_helpers/settings_env";
import { writeTempPackage } from "../../../test_helpers/temp_package";
import { logger } from "../../../logger";
import { metricsAreSuppressed, withoutMetrics } from "../../../telemetry";

// ──────────────────────────────────────────────────────────────────────
// getPackageLoadWorkerCount — env var parsing
// ──────────────────────────────────────────────────────────────────────

describe("getPackageLoadWorkerCount", () => {
   const workersFrom = (raw: string) =>
      withSettings({ env: { PACKAGE_LOAD_WORKERS: raw } }, () =>
         getPackageLoadWorkerCount(),
      );
   const refusal = (raw: string) =>
      `packageLoad.workers from PACKAGE_LOAD_WORKERS: expected an integer of at least 1, got "${raw}"`;

   it("defaults to 1 worker when env unset", () => {
      expect(withSettings({}, () => getPackageLoadWorkerCount())).toBe(1);
   });

   it("throws when env value is non-numeric", () => {
      expect(() => workersFrom("not-a-number")).toThrow(
         refusal("not-a-number"),
      );
   });

   it("throws when env value is negative", () => {
      expect(() => workersFrom("-2")).toThrow(refusal("-2"));
   });

   it("throws when env value is 0 (no in-process fallback)", () => {
      expect(() => workersFrom("0")).toThrow(refusal("0"));
   });

   it("honors positive overrides", () => {
      expect(workersFrom("4")).toBe(4);
   });
});

// ──────────────────────────────────────────────────────────────────────
// PackageLoadPool constructor validation
// ──────────────────────────────────────────────────────────────────────

describe("getPackageLoadSchemaCacheBytes", () => {
   const cacheBytesFrom = (raw?: string) =>
      withSettings(
         {
            env:
               raw === undefined
                  ? {}
                  : { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: raw },
         },
         () => getPackageLoadSchemaCacheBytes(),
      );

   it("takes the default when unset or empty, as a chart rendering an empty value leaves it", () => {
      expect(cacheBytesFrom()).toBe(DEFAULT_PACKAGE_LOAD_SCHEMA_CACHE_BYTES);
      expect(cacheBytesFrom(" ")).toBe(DEFAULT_PACKAGE_LOAD_SCHEMA_CACHE_BYTES);
   });

   it("honors 0, which disables the cache, and other byte counts", () => {
      expect(cacheBytesFrom("0")).toBe(0);
      expect(cacheBytesFrom("1048576")).toBe(1048576);
   });

   it("refuses a value that is not a byte count rather than ignoring it", () => {
      for (const raw of ["16MiB", "-1", "1.5", "lots"]) {
         expect(() => cacheBytesFrom(raw)).toThrow(
            `packageLoad.schemaCacheBytes from PACKAGE_LOAD_SCHEMA_CACHE_BYTES: expected an integer of at least 0, got "${raw}"`,
         );
      }
   });
});

describe("PackageLoadPool constructor", () => {
   it("throws when maxWorkers is 0", () => {
      expect(() => new PackageLoadPool(0)).toThrow(/maxWorkers >= 1/);
   });

   it("throws when maxWorkers is negative", () => {
      expect(() => new PackageLoadPool(-1)).toThrow(/maxWorkers >= 1/);
   });
});

describe("PackageLoadPool workerHeapUsedBytes", () => {
   /** A worker that holds about 50 MB once given a job, and blocks its thread when told to. */
   const HOLDING_WORKER = `
      import { parentPort } from "node:worker_threads";
      parentPort.on("message", (m) => {
         if (m.type === "shutdown") process.exit(0);
         if (m.type === "load-package") {
            globalThis.held = Array.from({ length: 200000 }, (_, i) => ({ name: "f" + i, at: [i, i + 1], next: { i } }));
            parentPort.postMessage({ type: "held" });
         }
         if (m.type === "block") {
            const end = Date.now() + m.ms;
            while (Date.now() < end);
         }
      });
      parentPort.postMessage({ type: "ready" });
   `;

   it("sums what the live workers hold, and never waits for one that is compiling", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-heap-"));
      const script = path.join(dir, "worker.mjs");
      fs.writeFileSync(script, HOLDING_WORKER);
      const pool = new PackageLoadPool(1, pathToFileURL(script));
      try {
         expect(await pool.workerHeapUsedBytes()).toBe(0);
         const load = pool.loadPackage({
            packagePath: dir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig: memoryDuckdbConfig().malloyConfig,
            defaultConnectionName: "duckdb",
         });
         load.catch(() => {});
         const { workers } = pool as unknown as {
            workers: { worker: Worker }[];
         };
         while (workers.length === 0) {
            await new Promise((resolve) => setTimeout(resolve, 5));
         }
         const { worker } = workers[0];
         await new Promise<void>((resolve) =>
            worker.on("message", (m: { type: string }) => {
               if (m.type === "held") resolve();
            }),
         );
         const held = await pool.workerHeapUsedBytes(5_000);
         expect(held).toBeGreaterThan(5 * 1024 * 1024);
         expect(pool.lastWorkerHeapUsedBytes).toBe(held);

         worker.postMessage({ type: "block", ms: 3_000 });
         await new Promise((resolve) => setTimeout(resolve, 100));
         const start = performance.now();
         expect(await pool.workerHeapUsedBytes(50)).toBe(held);
         expect(performance.now() - start).toBeLessThan(2_000);
      } finally {
         await pool.shutdown();
         fs.rmSync(dir, { recursive: true, force: true });
      }
      // A worker that is gone holds nothing.
      expect(await pool.workerHeapUsedBytes()).toBe(0);
      expect(pool.lastWorkerHeapUsedBytes).toBe(0);
   });
});

// ──────────────────────────────────────────────────────────────────────
// PackageLoadPool — real worker loads a package
//
// One shared pool across the describe; each test gets its own temp
// package directory and its own DuckDB connection.
// ──────────────────────────────────────────────────────────────────────

describe("PackageLoadPool (real worker)", () => {
   let pool: PackageLoadPool;
   let tempDir: string;

   beforeAll(() => {
      pool = new PackageLoadPool(1);
   });

   afterAll(async () => {
      await pool.shutdown();
      await __setPackageLoadPoolForTests(null);
   });

   beforeEach(() => {
      tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-compile-"));
   });

   afterEach(() => {
      if (tempDir) {
         fs.rmSync(tempDir, { recursive: true, force: true });
         tempDir = "";
      }
   });

   function writeManifest(dir: string, name = "pkg"): void {
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name, description: "test package" }),
      );
   }

   it("loads a trivial single-model package and returns a hydratable modelDef", async () => {
      writeManifest(tempDir);
      fs.writeFileSync(
         path.join(tempDir, "trivial.malloy"),
         `source: nums is duckdb.sql("select 1 as a, 2 as b") extend {
  measure: total is a.sum()
}`,
      );

      const { malloyConfig, duckdb } = memoryDuckdbConfig();
      try {
         const outcome = await pool.loadPackage({
            packagePath: tempDir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig,
            defaultConnectionName: "duckdb",
         });

         expect(outcome.packageMetadata.name).toBe("pkg");
         expect(outcome.models).toHaveLength(1);
         const m = outcome.models[0];
         expect(m.modelPath).toBe("trivial.malloy");
         expect(m.modelType).toBe("model");
         expect(m.compilationError).toBeUndefined();
         expect(m.modelDef).toBeDefined();
         expect(Array.isArray(m.sources)).toBe(true);
         expect(outcome.loadDurationMs).toBeGreaterThan(0);
      } finally {
         await duckdb.close();
      }
   });

   it("propagates a per-model compile failure in-band (not as a rejected Promise)", async () => {
      writeManifest(tempDir);
      fs.writeFileSync(
         path.join(tempDir, "broken.malloy"),
         `source: bad is duckdb.sql("select 1 as a") extend {
  measure: oops is THIS_FUNC_DOES_NOT_EXIST(a)
}`,
      );

      const { malloyConfig, duckdb } = memoryDuckdbConfig();
      try {
         const outcome = await pool.loadPackage({
            packagePath: tempDir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig,
            defaultConnectionName: "duckdb",
         });
         expect(outcome.models).toHaveLength(1);
         const m = outcome.models[0];
         expect(m.compilationError).toBeDefined();
         expect(m.modelDef).toBeUndefined();
      } finally {
         await duckdb.close();
      }
   });

   it("ignores embedded csv/parquet files (database probing is a main-thread concern)", async () => {
      // The worker is pure-CPU: it reads the manifest and compiles
      // .malloy files only. Database probing stays on the main thread
      // (Package.readDatabases) so the worker doesn't need to dlopen
      // duckdb-native. Verify that dropping a .csv next to the model
      // doesn't crash the worker and doesn't show up in the result.
      writeManifest(tempDir);
      fs.writeFileSync(path.join(tempDir, "rows.csv"), "a,b\n1,2\n3,4\n5,6\n");
      fs.writeFileSync(
         path.join(tempDir, "trivial.malloy"),
         `source: nums is duckdb.sql("select 1 as a") extend {\n  measure: total is a.sum()\n}`,
      );

      const { malloyConfig, duckdb } = memoryDuckdbConfig();
      try {
         const outcome = await pool.loadPackage({
            packagePath: tempDir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig,
            defaultConnectionName: "duckdb",
         });
         expect(outcome.models).toHaveLength(1);
         expect(outcome.models[0].compilationError).toBeUndefined();
      } finally {
         await duckdb.close();
      }
   });

   it("compiles each model over the load's shared imports, keeping its own problems and data styles (#1566)", async () => {
      // index imports a then b; both import base. index, a and b are each
      // compiled once with their imports from the load's cache.
      writeManifest(tempDir);
      const write = (rel: string, text: string) =>
         fs.writeFileSync(path.join(tempDir, rel), text);
      write("base_styles.json", '{"shared":{"renderer":"base"}}');
      write("b_styles.json", '{"shared":{"renderer":"b"}}');
      write(
         "base.malloy",
         `--! styles base_styles.json
source: base is duckdb.sql("select 1 as a") extend {
  dimension: nothing is null
}`,
      );
      write("a.malloy", 'import "base.malloy"\nsource: a is base\n');
      write(
         "b.malloy",
         '--! styles b_styles.json\nimport "base.malloy"\nsource: b is base\n',
      );
      write(
         "index.malloy",
         `import "a.malloy"
import "b.malloy"
source: top is a extend { dimension: also_nothing is null }`,
      );

      const { malloyConfig, duckdb } = memoryDuckdbConfig();
      try {
         const outcome = await pool.loadPackage({
            packagePath: tempDir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig,
            defaultConnectionName: "duckdb",
            collectProblems: true,
         });
         const byPath = new Map(outcome.models.map((m) => [m.modelPath, m]));
         expect([...byPath.keys()].sort()).toEqual([
            "a.malloy",
            "b.malloy",
            "base.malloy",
            "index.malloy",
         ]);
         for (const m of outcome.models) {
            expect(m.compilationError).toBeUndefined();
         }
         // base, a and b are imported, so stored; a and b each get base from
         // the store, and index gets a and b.
         expect(outcome.timings.translationsStored).toBe(3);
         expect(outcome.timings.translationsReused).toBe(4);
         // As a Runtime of the model's own read them: its file, then its
         // imports in the order Malloy reads them, later ones winning.
         expect(byPath.get("base.malloy")!.dataStyles).toEqual({
            shared: { renderer: "base" },
         });
         expect(byPath.get("a.malloy")!.dataStyles).toEqual({
            shared: { renderer: "base" },
         });
         expect(byPath.get("b.malloy")!.dataStyles).toEqual({
            shared: { renderer: "base" },
         });
         // index reads a, b, then base.
         expect(byPath.get("index.malloy")!.dataStyles).toEqual({
            shared: { renderer: "base" },
         });
         const warningsAt = (modelPath: string) =>
            (byPath.get(modelPath)!.problems ?? [])
               .filter(
                  (p) =>
                     (p as { code?: string }).code ===
                     "null-typed-field-definition",
               )
               .map((p) =>
                  path.basename((p as { at?: { url?: string } }).at?.url ?? ""),
               );
         // Each file's warning is reported by its own model; an importer that
         // took base from the cache reports only its own (the package compile
         // dedupes them across models anyway).
         expect(warningsAt("base.malloy")).toEqual(["base.malloy"]);
         expect(warningsAt("index.malloy")).toEqual(["index.malloy"]);
      } finally {
         await duckdb.close();
      }
   });

   it("serves a model the same whoever imports it (#1566)", async () => {
      // Importing a persistable source makes the translator record each
      // source's `#@ persist` flag on the imported model's registry entry. The
      // import must not reach the imported model's own result.
      const base = `source: facts is duckdb.sql("select 1 as a") -> { group_by: a }\n`;
      const importer = `import "base.malloy"\nsource: top is facts extend { measure: n is count() }\n`;
      const { malloyConfig, duckdb } = memoryDuckdbConfig();
      const baseModelDef = async (withImporter: boolean) => {
         const dir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-alone-"));
         try {
            writeManifest(dir);
            fs.writeFileSync(path.join(dir, "base.malloy"), base);
            if (withImporter) {
               fs.writeFileSync(path.join(dir, "importer.malloy"), importer);
            }
            const outcome = await pool.loadPackage({
               packagePath: dir,
               packageName: "pkg",
               environmentName: "env",
               malloyConfig,
               defaultConnectionName: "duckdb",
            });
            for (const m of outcome.models) {
               expect(m.compilationError).toBeUndefined();
            }
            const model = outcome.models.find(
               (m) => m.modelPath === "base.malloy",
            );
            // Malloy names each compile's query sources with a fresh UUID.
            return (
               JSON.stringify(model?.modelDef)
                  // The directory appears as a path and as a file URL.
                  .replaceAll(path.basename(dir), "<pkg>")
                  .replace(
                     /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g,
                     "<uuid>",
                  )
            );
         } finally {
            fs.rmSync(dir, { recursive: true, force: true });
         }
      };
      try {
         expect(await baseModelDef(true)).toBe(await baseModelDef(false));
      } finally {
         await duckdb.close();
      }
   });

   it("keeps an imported file's data styles when its path is not plain ASCII (#1566)", async () => {
      // A file is read under its encoded URL; a modelDef's dependencies name
      // it decoded. Both must find its styles.
      writeManifest(tempDir);
      fs.mkdirSync(path.join(tempDir, "my models"));
      fs.writeFileSync(
         path.join(tempDir, "my models", "styles.json"),
         '{"k":{"renderer":"bar_chart"}}',
      );
      fs.writeFileSync(
         path.join(tempDir, "my models", "bäse.malloy"),
         `--! styles styles.json\nsource: base is duckdb.sql("select 1 as x")\n`,
      );
      for (const importer of ["root.malloy", "other.malloy"]) {
         fs.writeFileSync(
            path.join(tempDir, importer),
            `import "my models/bäse.malloy"\nsource: s is base\n`,
         );
      }
      const { malloyConfig, duckdb } = memoryDuckdbConfig();
      try {
         const outcome = await pool.loadPackage({
            packagePath: tempDir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig,
            defaultConnectionName: "duckdb",
         });
         expect(outcome.models.map((m) => m.modelPath).sort()).toEqual([
            "my models/bäse.malloy",
            "other.malloy",
            "root.malloy",
         ]);
         for (const m of outcome.models) {
            expect(m.compilationError).toBeUndefined();
            expect(m.dataStyles).toEqual({ k: { renderer: "bar_chart" } });
         }
      } finally {
         await duckdb.close();
      }
   });

   it("fails the models of an import cycle, and only those, without holding the load (#1566)", async () => {
      // a -> b -> c -> a. Malloy has no import-cycle check of its own (the
      // translator overflows its stack), so each of these fails as it did
      // before the job cache; nothing is cached from them, and the load ends.
      writeManifest(tempDir);
      const write = (rel: string, text: string) =>
         fs.writeFileSync(path.join(tempDir, rel), text);
      const src = (name: string) =>
         `source: ${name} is duckdb.sql("select 1 as a")\n`;
      write("a.malloy", `import "b.malloy"\n${src("a")}`);
      write("b.malloy", `import "c.malloy"\n${src("b")}`);
      write("c.malloy", `import "a.malloy"\n${src("c")}`);
      write("into_cycle.malloy", `import "a.malloy"\n${src("into")}`);
      write("free.malloy", src("free"));

      const { malloyConfig, duckdb } = memoryDuckdbConfig();
      try {
         const outcome = await pool.loadPackage({
            packagePath: tempDir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig,
            defaultConnectionName: "duckdb",
         });
         const failed = outcome.models
            .filter((m) => m.compilationError !== undefined)
            .map((m) => m.modelPath)
            .sort();
         expect(failed).toEqual([
            "a.malloy",
            "b.malloy",
            "c.malloy",
            "into_cycle.malloy",
         ]);
         const free = outcome.models.find((m) => m.modelPath === "free.malloy");
         expect(free?.compilationError).toBeUndefined();
         expect(free?.modelDef).toBeDefined();
      } finally {
         await duckdb.close();
      }
   });
});

// ──────────────────────────────────────────────────────────────────────
// PackageLoadPool — shutdown rejects new submissions
// Separate describe so the shutdown doesn't poison the shared pool above.
// ──────────────────────────────────────────────────────────────────────

describe("PackageLoadPool (main-thread work budget)", () => {
   let tempDir: string;
   beforeEach(() => {
      tempDir = writeTempPackage({}, { prefix: "publisher-budget-" }).dir;
      fs.writeFileSync(
         path.join(tempDir, "orders.malloy"),
         `##! experimental { persistence composite_sources }

source: orders is duckdb.sql("""
  SELECT 1 AS order_id, 10 AS amount, 'A' AS category
""") extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
  # bar_chart
  view: by_category is { group_by: category; aggregate: total }
}

#(materialize) name="by_category_table"
source: by_category_table is orders -> by_category
`,
      );
   });
   afterEach(() => {
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   async function loadWith(budget?: number) {
      const pool = new PackageLoadPool(
         1,
         undefined,
         budget === undefined ? {} : { mainThreadWorkBudgetMs: budget },
      );
      const { malloyConfig, duckdb } = memoryDuckdbConfig();
      try {
         return await pool.loadPackage({
            packagePath: tempDir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig,
            defaultConnectionName: "duckdb",
            computeBuildPlan: true,
            withEntities: true,
         });
      } finally {
         await pool.shutdown();
         await duckdb.close();
      }
   }

   it("does the main thread's work within the budget", async () => {
      const outcome = await loadWith();
      expect(outcome.buildPlan?.ok).toBe(true);
      expect(outcome.models[0].renderTagResults?.length).toBe(1);
      // The render-tag check reads the schema, not the SQL.
      expect(outcome.models[0].renderTagResults?.[0].result).not.toHaveProperty(
         "sql",
      );
      const entities = outcome.models[0].entities;
      expect(entities?.status).toBe("planned");
      if (entities?.status !== "planned") return;
      expect(entities.relativePath).toBe(outcome.models[0].modelPath);
      expect(entities.packageRoot).toBe(tempDir);
      // No `explores`, so no boundary: nothing is taken provisionally.
      expect(entities.provisional).toBe(false);
      expect(entities.metadata.map((s) => s.sourceName)).toEqual([
         "orders",
         "by_category_table",
      ]);
   });

   it("leaves the render-tag results and plan to the main thread past the budget", async () => {
      const outcome = await loadWith(0);
      expect(outcome.models[0].compilationError).toBeUndefined();
      // No target reached, so the main thread prepares all of them.
      expect(outcome.models[0].renderTagResults).toEqual([]);
      expect(outcome.buildPlan).toBeUndefined();
      // The main thread plans the entities itself.
      expect(outcome.models[0].entities).toBeUndefined();
   });
});

describe("PackageLoadPool (work for the main thread)", () => {
   let tempDir: string;
   beforeEach(() => {
      tempDir = writeTempPackage({}, { prefix: "publisher-prep-" }).dir;
   });
   afterEach(() => {
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   /**
    * A pool and a DuckDB connection whose table-schema fetches, as this
    * thread answers the worker's, are recorded and held up by `hold`.
    */
   async function setUp(
      hold: (tables: string[]) => Promise<void>,
      options: {
         jobTimeoutMs?: number;
         mainThreadWorkBudgetMs?: number;
         refusedReadRetry?: RefusedReadRetry;
         workers?: number;
      } = {},
   ) {
      const pool = new PackageLoadPool(
         options.workers ?? 1,
         undefined,
         options,
      );
      const { malloyConfig, duckdb } = memoryDuckdbConfig();
      const tableFetches: string[][] = [];
      const fetch = duckdb.fetchSchemaForTables.bind(duckdb);
      duckdb.fetchSchemaForTables = async (tables, fetchOptions) => {
         const paths = Object.values(tables);
         tableFetches.push(paths);
         await hold(paths);
         return fetch(tables, fetchOptions);
      };
      const load = (computeBuildPlan: boolean, refreshSchemas = false) =>
         pool.loadPackage({
            packagePath: tempDir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig,
            defaultConnectionName: "duckdb",
            computeBuildPlan,
            ...(refreshSchemas ? { refreshSchemas } : {}),
         });
      const tearDown = async () => {
         await pool.shutdown();
         await duckdb.close();
      };
      return { duckdb, malloyConfig, pool, tableFetches, load, tearDown };
   }

   const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

   it("drops a busy worker's schemas once its job ends, and waits for no worker", async () => {
      fs.writeFileSync(
         path.join(tempDir, "m.malloy"),
         `source: s is duckdb.table('kept_t')\n`,
      );
      let release: () => void = () => {};
      let gate = Promise.resolve();
      const { duckdb, pool, tableFetches, load, tearDown } = await setUp(
         () => gate,
      );
      try {
         await duckdb.runSQL("create or replace table kept_t as select 1 as a");
         await duckdb.runSQL("create or replace table held_t as select 1 as a");
         await load(false);
         await load(false);
         // The worker answers the second load.
         expect(tableFetches).toEqual([["kept_t"]]);

         fs.writeFileSync(
            path.join(tempDir, "held.malloy"),
            `source: h is duckdb.table('held_t')\n`,
         );
         gate = new Promise<void>((resolve) => (release = resolve));
         const busy = load(false);
         while (tableFetches.length < 2) await sleep(5);
         // Returns while the job is still held.
         pool.forgetSchemas();
         release();
         expect((await busy).models).toHaveLength(2);
         // The job itself went on with what the worker had.
         expect(tableFetches).toEqual([["kept_t"], ["held_t"]]);

         await load(false);
         expect(tableFetches.slice(2).flat().sort()).toEqual([
            "held_t",
            "kept_t",
         ]);
      } finally {
         release();
         await tearDown();
      }
   }, 20_000);

   it("counts this thread's schema read as background work until it settles, past the load's timeout", async () => {
      fs.writeFileSync(
         path.join(tempDir, "m.malloy"),
         `source: s is duckdb.table('counted_t')\n`,
      );
      const before = backgroundWorkInFlight();
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const { duckdb, load, tearDown } = await setUp(() => gate, {
         jobTimeoutMs: 1_500,
      });
      try {
         await duckdb.runSQL(
            "create or replace table counted_t as select 1 as a",
         );
         // The load's deadline ends its worker; the read on this thread runs on.
         await load(false).catch(() => undefined);
         expect(backgroundWorkInFlight()).toBeGreaterThan(before);
         release();
         const deadline = Date.now() + 5_000;
         while (backgroundWorkInFlight() > before && Date.now() < deadline) {
            await sleep(20);
         }
         expect(backgroundWorkInFlight()).toBe(before);
      } finally {
         release();
         await tearDown();
      }
   }, 20_000);

   it("runs this thread's schema reads for a job waiting for a session until the job's cutoff, not sessions.waitMs (phase 2)", async () => {
      fs.writeFileSync(
         path.join(tempDir, "m.malloy"),
         `source: s is duckdb.table('cutoff_t')\n`,
      );
      const seen: (number | undefined)[] = [];
      const { duckdb, load, tearDown } = await setUp(
         async () => {
            seen.push(waitDeadlineOf(currentSessionScope()));
         },
         { jobTimeoutMs: 30_000 },
      );
      try {
         await duckdb.runSQL(
            "create or replace table cutoff_t as select 1 as a",
         );
         const started = performance.now();
         await load(false);
         expect(seen.length).toBeGreaterThan(0);
         for (const until of seen) {
            // Twice the compile budget out, past sessions.waitMs (10 s).
            expect(until).toBeDefined();
            expect(until! - started).toBeGreaterThan(30_000);
         }
      } finally {
         await tearDown();
      }
   });

   it("starts a model once its own imports have compiled, not after unrelated ones (#1566)", async () => {
      // slow's table answers only once importer has asked for its own, and
      // importer imports only base. Were importer to wait for every model
      // compiled before it, slow included, the job would time out.
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: base is duckdb.sql("select 1 as a")\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "slow.malloy"),
         `source: slow is duckdb.table('held_slow_t')\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "importer.malloy"),
         `import "base.malloy"\nsource: mine is duckdb.table('held_mine_t')\n`,
      );
      let importerAsked!: () => void;
      const importerAsks = new Promise<void>((r) => (importerAsked = r));
      const { duckdb, load, tearDown } = await setUp(
         (tables) => {
            if (tables.includes("held_mine_t")) importerAsked();
            return tables.includes("held_slow_t")
               ? importerAsks
               : Promise.resolve();
         },
         { jobTimeoutMs: 20000 },
      );
      try {
         await duckdb.runSQL(
            "create or replace table held_slow_t as select 1 as a",
         );
         await duckdb.runSQL(
            "create or replace table held_mine_t as select 1 as b",
         );
         const outcome = await load(false);
         for (const m of outcome.models) {
            expect(m.compilationError).toBeUndefined();
         }
      } finally {
         await tearDown();
      }
   });

   it("hands on what a timed-out job's plan had found, since the plan never comes back", async () => {
      // The malformed tag is a finding of one model's plan; the other model
      // waits on a table forever, so the job times out after it.
      fs.writeFileSync(
         path.join(tempDir, "malformed.malloy"),
         `##! experimental.persistence
source: base is duckdb.sql("select 1 as a")
#@ persist name="t" (
source: t is base -> { group_by: a }
`,
      );
      fs.writeFileSync(
         path.join(tempDir, "stuck.malloy"),
         `source: stuck is duckdb.table('never_answered')\n`,
      );
      const { tearDown, load } = await setUp(
         (tables) =>
            tables.includes("never_answered")
               ? new Promise<void>(() => {})
               : Promise.resolve(),
         // Room for a fresh worker to start and send the finding before the
         // stuck model times the job out (1.5s was not enough on Windows CI).
         { jobTimeoutMs: 5000 },
      );
      const handed: { codes: string[]; packageName: string }[] = [];
      const previous = observeUnreturnedPlanFindings(
         (diagnostics, packageName) =>
            handed.push({ codes: diagnostics.map((d) => d.code), packageName }),
      );
      try {
         await expect(load(true)).rejects.toThrow(
            /ran past twice packageLoad\.jobTimeoutMs/,
         );
         expect(handed).toEqual([
            { codes: ["persist_annotation_unparseable"], packageName: "pkg" },
         ]);
      } finally {
         if (previous) observeUnreturnedPlanFindings(previous);
         await tearDown();
      }
   });

   it("returns what the plan's derivation found with the plan, for this thread to log", async () => {
      // A malformed `#@ persist` tag is a finding of the worker's plan
      // collection: returned with the plan, never logged in the worker, so
      // the main thread logs it once with the package's name.
      fs.writeFileSync(
         path.join(tempDir, "malformed.malloy"),
         `##! experimental.persistence
source: base is duckdb.sql("select 1 as a")
#@ persist name="t" (
source: t is base -> { group_by: a }
`,
      );
      const { tearDown, load } = await setUp(() => Promise.resolve());
      const { logger } = await import("../../../logger");
      const logSpy = spyOn(logger, "log");
      try {
         const outcome = await load(true);
         expect(outcome.buildPlan?.diagnostics).toContainEqual({
            code: "persist_annotation_unparseable",
            level: "debug",
            message: "Persist annotation issue",
            fields: {
               modelPath: "malformed.malloy",
               code: "persist-unparseable",
               severity: "error",
            },
         });
         expect(
            logSpy.mock.calls
               .map(([entry]) => entry as unknown as Record<string, unknown>)
               .some((entry) =>
                  String(entry.message).startsWith("Persist annotation issue"),
               ),
         ).toBe(false);
      } finally {
         logSpy.mockRestore();
         await tearDown();
      }
   });

   it("stops preparing for this thread once a model fails in a load that wants a plan", async () => {
      fs.writeFileSync(
         path.join(tempDir, "good.malloy"),
         `source: good is duckdb.table('slow_t') extend {
  # bar_chart
  view: by_a is { group_by: a }
}
`,
      );
      // The good model's compile waits on its table, so the broken one has
      // failed by the time the good one is ready for its share.
      const { duckdb, load, tearDown } = await setUp((tables) =>
         tables.includes("slow_t") ? sleep(500) : Promise.resolve(),
      );
      try {
         await duckdb.runSQL("create table slow_t as select 1 as a");
         const brokenPath = path.join(tempDir, "broken.malloy");
         fs.writeFileSync(
            brokenPath,
            `source: broken is duckdb.sql("select 1 as a") extend {
  dimension: b is no_such_field
}
`,
         );
         const outcome = await load(true);
         const byPath = new Map(outcome.models.map((m) => [m.modelPath, m]));
         expect(byPath.get("broken.malloy")?.compilationError).toBeDefined();
         expect(byPath.get("good.malloy")?.compilationError).toBeUndefined();
         expect(byPath.get("good.malloy")?.renderTagResults).toBeUndefined();
         expect(outcome.buildPlan).toBeUndefined();

         // Without the broken model, the good one's results are prepared.
         fs.rmSync(brokenPath);
         const alone = await load(true);
         expect(alone.models[0].renderTagResults?.length).toBe(1);
      } finally {
         await tearDown();
      }
   });

   it("asks this thread once for a table every model waits on, sharing a failed fetch's error", async () => {
      for (let i = 0; i < 5; i++) {
         fs.writeFileSync(
            path.join(tempDir, `m${i}.malloy`),
            `source: s${i} is duckdb.table('missing_t')\n`,
         );
      }
      // Held long enough for every model's compile to ask for the table
      // while the first request is still out.
      const { tableFetches, load, tearDown } = await setUp((tables) =>
         tables.includes("missing_t") ? sleep(300) : Promise.resolve(),
      );
      try {
         const outcome = await load(false);
         expect(outcome.models).toHaveLength(5);
         for (const model of outcome.models) {
            expect(model.compilationError?.message).toContain("missing_t");
         }
         expect(
            tableFetches.filter((paths) => paths.includes("missing_t")),
         ).toHaveLength(1);
      } finally {
         await tearDown();
      }
   });

   it("loads a package whose compile fits the job timeout, with the work for this thread on top", async () => {
      // With the worker's schema cache off, the compile waits 1000 ms on its
      // table and the rollup companion's compile then waits 3500 ms on it again. The
      // compile fits a 4000 ms timeout with room to spare before the worker's
      // deadline at three quarters of it (3000 ms), and the job, at 4500 ms or
      // more, runs past the timeout itself. The companion ends past the
      // deadline, and the plan parts read from it need no recompile of the
      // model, so the worker still collects them rather than leaving the whole
      // plan, and a compile of every model, to this thread.
      fs.writeFileSync(
         path.join(tempDir, "orders.malloy"),
         `##! experimental { persistence composite_sources }

source: orders is duckdb.table('limit_t') extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
      );
      const cacheOff = installSettings({
         env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0" },
      });
      let limitFetches = 0;
      const { duckdb, load, tearDown } = await setUp(
         (tables) => {
            if (!tables.includes("limit_t")) return Promise.resolve();
            limitFetches += 1;
            return sleep(limitFetches === 1 ? 1000 : 3500);
         },
         { jobTimeoutMs: 4000 },
      );
      try {
         await duckdb.runSQL(
            "create or replace table limit_t as select 10 as amount, 'A' as category",
         );
         const outcome = await load(true);
         expect(outcome.models[0].compilationError).toBeUndefined();
         expect(outcome.buildPlan?.ok).toBe(true);
      } finally {
         await tearDown();
         cacheOff.restore();
      }
   }, 20000);

   it("derives the plan from the companion the worker compiled for this thread, not from a second compile", async () => {
      fs.writeFileSync(
         path.join(tempDir, "orders.malloy"),
         `##! experimental { persistence composite_sources }

source: orders is duckdb.table('shared_t') extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
      );
      // With the worker's schema cache off, every compile fetches the table:
      // the model's, the rollup companion's, and a second one's if the plan
      // compiled its own.
      const cacheOff = installSettings({
         env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0" },
      });
      const { duckdb, tableFetches, load, tearDown } = await setUp(() =>
         Promise.resolve(),
      );
      try {
         await duckdb.runSQL(
            "create or replace table shared_t as select 10 as amount, 'A' as category",
         );
         const outcome = await load(true);
         expect(outcome.buildPlan?.ok).toBe(true);
         expect(
            tableFetches.filter((paths) => paths.includes("shared_t")),
         ).toHaveLength(2);
      } finally {
         await tearDown();
         cacheOff.restore();
      }
   });

   it("stops a load at its database's first busy read with a 503, not a compile error, and frees the worker", async () => {
      // Each model reads its own table, and the connection answers every read
      // the way a database with no free session does. Before, the compile went
      // on table by table (each a session wait in production) and the load
      // ended, minutes later, as a compile error that parks the version.
      for (let i = 0; i < 4; i++) {
         fs.writeFileSync(
            path.join(tempDir, `m${i}.malloy`),
            `source: s${i} is duckdb.table('busy_t${i}')\n`,
         );
      }
      const busy =
         "Connection 'duckdb' has no free database session: this server opens at most 10 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.";
      const { duckdb, load, tearDown } = await setUp(() => Promise.resolve(), {
         jobTimeoutMs: 60_000,
      });
      const realFetch = duckdb.fetchSchemaForTables;
      let busyReads = 0;
      duckdb.fetchSchemaForTables = async (tables) => {
         busyReads += 1;
         return {
            schemas: {},
            errors: Object.fromEntries(
               Object.keys(tables).map((key) => [key, busy]),
            ),
         };
      };
      try {
         const started = performance.now();
         const error = await loadOutcomeOrThrow(load(false)).then(
            () => undefined,
            (err: unknown) => err,
         );
         expect(error).toBeInstanceOf(DatabaseBusyError);
         expect((error as Error).message).toContain("Connection 'duckdb'");
         expect((error as Error).message).toContain(
            "has no free database session",
         );
         expect(
            internalErrorToHttpError(error as Error, { log: false }).status,
         ).toBe(503);
         expect(busyReads).toBeGreaterThan(0);
         // Well inside the job's limit: the load did not wait out the compile.
         expect(performance.now() - started).toBeLessThan(10_000);

         // The database has room again: the same single worker takes the next
         // load, once the stopped compile has ended, and serves it.
         duckdb.fetchSchemaForTables = realFetch;
         for (let i = 0; i < 4; i++) {
            await duckdb.runSQL(
               `create or replace table busy_t${i} as select ${i} as a`,
            );
         }
         const outcome = await load(false);
         expect(outcome.models).toHaveLength(4);
         for (const model of outcome.models) {
            expect(model.compilationError).toBeUndefined();
         }
      } finally {
         duckdb.fetchSchemaForTables = realFetch;
         await tearDown();
      }
   }, 30_000);

   it("stops a file's first schema read at its first busy table, not after every table (#2162)", async () => {
      // One file, four tables on one connection: the worker asks for all of
      // them in one request. Before, every table was read (each a session
      // wait in production) before the busy check ran.
      fs.writeFileSync(
         path.join(tempDir, "m.malloy"),
         [0, 1, 2, 3]
            .map((i) => `source: s${i} is duckdb.table('busy_one_t${i}')`)
            .join("\n") + "\n",
      );
      const busy =
         "Connection 'duckdb' has no free database session: this server opens at most 10 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.";
      const { duckdb, load, tearDown } = await setUp(() => Promise.resolve(), {
         jobTimeoutMs: 60_000,
      });
      const realFetch = duckdb.fetchSchemaForTables;
      const tablesRead: string[] = [];
      duckdb.fetchSchemaForTables = async (tables) => {
         tablesRead.push(...Object.values(tables));
         return {
            schemas: {},
            errors: Object.fromEntries(
               Object.keys(tables).map((key) => [key, busy]),
            ),
         };
      };
      try {
         const error = await loadOutcomeOrThrow(load(false)).then(
            () => undefined,
            (err: unknown) => err,
         );
         expect(error).toBeInstanceOf(DatabaseBusyError);
         expect(
            internalErrorToHttpError(error as Error, { log: false }).status,
         ).toBe(503);
         expect(tablesRead).toHaveLength(1);
      } finally {
         duckdb.fetchSchemaForTables = realFetch;
         await tearDown();
      }
   }, 30_000);

   /**
    * Four models, each over its own table, and a fifth over SQL, and a
    * connection that answers each table's and the SQL's first `refusals`
    * reads with `message`, then reads it. Retries wait at most 4 ms. `refresh` loads
    * as a reload does, reading every schema again. Returns how many times
    * each table, and the SQL, was read.
    */
   async function loadRefused(
      message: string,
      refusals: number,
      refresh = false,
   ) {
      for (let i = 0; i < 4; i++) {
         fs.writeFileSync(
            path.join(tempDir, `m${i}.malloy`),
            `source: s${i} is duckdb.table('refused_t${i}')\n`,
         );
      }
      fs.writeFileSync(
         path.join(tempDir, "m4.malloy"),
         `source: q is duckdb.sql("select 4 as a")\n`,
      );
      const { duckdb, load, tearDown } = await setUp(() => Promise.resolve(), {
         jobTimeoutMs: 60_000,
         refusedReadRetry: {
            ...REFUSED_READ_RETRY,
            baseDelayMs: 1,
            maxDelayMs: 4,
         },
      });
      for (let i = 0; i < 4; i++) {
         await duckdb.runSQL(
            `create or replace table refused_t${i} as select ${i} as a`,
         );
      }
      const realFetch = duckdb.fetchSchemaForTables.bind(duckdb);
      const reads = new Map<string, number>();
      duckdb.fetchSchemaForTables = async (tables, options) => {
         const refused: Record<string, string> = {};
         const readable: Record<string, string> = {};
         for (const [key, p] of Object.entries(tables)) {
            const n = (reads.get(p) ?? 0) + 1;
            reads.set(p, n);
            if (n <= refusals) refused[key] = message;
            else readable[key] = p;
         }
         const read = await realFetch(readable, options);
         return {
            schemas: read.schemas,
            errors: { ...read.errors, ...refused },
         };
      };
      const realSqlFetch = duckdb.fetchSchemaForSQLStruct.bind(duckdb);
      duckdb.fetchSchemaForSQLStruct = async (sentence, options) => {
         const n = (reads.get("sql") ?? 0) + 1;
         reads.set("sql", n);
         if (n <= refusals) return { error: message };
         return realSqlFetch(sentence, options);
      };
      try {
         const outcome = await loadOutcomeOrThrow(load(false, refresh)).then(
            (o) => ({ ok: o }),
            (err: unknown) => ({ err }),
         );
         return { outcome, reads };
      } finally {
         duckdb.fetchSchemaForTables = realFetch;
         duckdb.fetchSchemaForSQLStruct = realSqlFetch;
         await tearDown();
      }
   }

   const REFUSED =
      "Error fetching schema for refused: (EMAXCONNSESSION) max clients reached in session mode - max clients are limited to pool_size: 15";

   for (const refresh of [false, true]) {
      it(`reads again a table or SQL the database refused at once, and loads once it reads${refresh ? ", on a load that reads every schema again" : ""}`, async () => {
         const { logger } = await import("../../../logger");
         const warnSpy = spyOn(logger, "warn");
         let retryLogs: Record<string, unknown>[];
         let result: Awaited<ReturnType<typeof loadRefused>>;
         try {
            result = await loadRefused(REFUSED, 2, refresh);
            retryLogs = (warnSpy.mock.calls as unknown as unknown[][])
               .filter(([message]) =>
                  String(message).includes("refused a schema read; retrying"),
               )
               .map(([, meta]) => meta as Record<string, unknown>);
         } finally {
            warnSpy.mockRestore();
         }
         const { outcome, reads } = result;
         expect("ok" in outcome).toBe(true);
         const ok = (
            outcome as { ok: { models: { compilationError?: unknown }[] } }
         ).ok;
         expect(ok.models).toHaveLength(5);
         for (const model of ok.models) {
            expect(model.compilationError).toBeUndefined();
         }
         // Two refusals, then the read that answers.
         expect([...reads.values()]).toEqual([3, 3, 3, 3, 3]);
         // One warn per retry, naming the connection, the attempt and the wait.
         expect(retryLogs.length).toBeGreaterThan(0);
         for (const meta of retryLogs) {
            expect(meta.connection).toBe("duckdb");
            expect([1, 2]).toContain(meta.attempt as number);
            expect(meta.retryInMs).toBeLessThanOrEqual(4);
            expect(String(meta.error)).toContain("EMAXCONNSESSION");
         }
      }, 30_000);
   }

   it("stops a load as busy after three retries of a refused read, never more", async () => {
      const { outcome, reads } = await loadRefused(REFUSED, Infinity);
      const err = (outcome as { err?: unknown }).err;
      expect(err).toBeInstanceOf(DatabaseBusyError);
      expect(
         internalErrorToHttpError(err as Error, { log: false }).status,
      ).toBe(503);
      // The first read and three retries; a load stopped as busy reads no more.
      expect(Math.max(...reads.values())).toBe(4);
   }, 30_000);

   it("does not read again a table whose read already waited", async () => {
      const { outcome, reads } = await loadRefused(
         "Connection 'duckdb' has no free database session: this server opens at most 10 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.",
         Infinity,
      );
      expect((outcome as { err?: unknown }).err).toBeInstanceOf(
         DatabaseBusyError,
      );
      expect(Math.max(...reads.values())).toBe(1);
   }, 30_000);

   describe("a refusal of the DuckDB instance", () => {
      const refusals: Array<
         [
            string,
            () => Error,
            string,
            "connection_replacing" | "connection_unrecoverable",
         ]
      > = [
         [
            "being replaced",
            () => new DuckDBInstanceReplacingError(),
            "CONNECTION_REPLACING",
            "connection_replacing",
         ],
         [
            "lost until a restart",
            () => new DuckDBInstanceUnrecoverableError(),
            "CONNECTION_UNRECOVERABLE",
            "connection_unrecoverable",
         ],
         [
            "a lost DuckLake catalog",
            () => new DuckLakeCatalogUnavailableError("lake"),
            "CONNECTION_REPLACING",
            "connection_replacing",
         ],
      ];

      /** The 503 `error` answers with, and the status label its load metric carries. */
      const answered = (error: unknown) => {
         const http = internalErrorToHttpError(error as Error, { log: false });
         return {
            status: http.status,
            reason: (http.json as { reason?: string }).reason,
            label: packageLoadFailureStatus(error),
         };
      };

      it.each(refusals)(
         "stops a load whose schema read reports it only as text, %s, with the typed refusal and not a compile error",
         async (_name, make, reason, label) => {
            const { outcome, reads } = await loadRefused(
               make().message,
               Infinity,
            );
            const err = (outcome as { err?: unknown }).err;
            expect(err).toBeInstanceOf(make().constructor);
            expect(answered(err)).toEqual({ status: 503, reason, label });
            // Not read again: nothing here clears within a retry's wait.
            expect(Math.max(...reads.values())).toBe(1);
         },
         30_000,
      );

      it.each(refusals)(
         "stops a load whose schema read throws it, %s, with the typed refusal",
         async (_name, make, reason, label) => {
            fs.writeFileSync(
               path.join(tempDir, "m.malloy"),
               `source: s is duckdb.table('refused_t')\n`,
            );
            const { duckdb, load, tearDown } = await setUp(() =>
               Promise.resolve(),
            );
            duckdb.fetchSchemaForTables = async () => {
               throw make();
            };
            try {
               const err = await loadOutcomeOrThrow(load(false)).then(
                  () => undefined,
                  (e: unknown) => e,
               );
               expect(err).toBeInstanceOf(make().constructor);
               expect(answered(err)).toEqual({ status: 503, reason, label });
            } finally {
               await tearDown();
            }
         },
         30_000,
      );

      it.each(refusals)(
         "stops a load whose connection lookup is refused, %s, with the typed refusal",
         async (_name, make, reason, label) => {
            fs.writeFileSync(
               path.join(tempDir, "m.malloy"),
               `source: s is duckdb.table('refused_t')\n`,
            );
            const { malloyConfig, load, tearDown } = await setUp(() =>
               Promise.resolve(),
            );
            const connections = malloyConfig.connections as unknown as {
               lookupConnection(name: string): Promise<unknown>;
            };
            connections.lookupConnection = async () => {
               throw make();
            };
            try {
               const err = await loadOutcomeOrThrow(load(false)).then(
                  () => undefined,
                  (e: unknown) => e,
               );
               expect(err).toBeInstanceOf(make().constructor);
               expect(answered(err)).toEqual({ status: 503, reason, label });
            } finally {
               await tearDown();
            }
         },
         30_000,
      );

      it.each(refusals)(
         "stops a load whose .sql() read reports it only as text, %s, with the typed refusal",
         async (_name, make, reason, label) => {
            fs.writeFileSync(
               path.join(tempDir, "m.malloy"),
               `source: q is duckdb.sql("select 4 as a")\n`,
            );
            const { duckdb, load, tearDown } = await setUp(() =>
               Promise.resolve(),
            );
            duckdb.fetchSchemaForSQLStruct = async () => ({
               error: make().message,
            });
            try {
               const err = await loadOutcomeOrThrow(load(false)).then(
                  () => undefined,
                  (e: unknown) => e,
               );
               expect(err).toBeInstanceOf(make().constructor);
               expect(answered(err)).toEqual({ status: 503, reason, label });
            } finally {
               await tearDown();
            }
         },
         30_000,
      );

      describe("when a read of the load killed the instance", () => {
         const KILLER =
            "INTERNAL Error: Attempted to dereference shared_ptr that is NULL!";
         // A busy answer the pool does not read again (one it reads again is re-asked, with the retry's own order of reads).
         const BUSY =
            "Client has encountered a connection error and is not queryable";

         it.each(refusals)(
            "keeps the compile error when the first table's read raises the fatal error and its siblings come back with the text of %s",
            async (_name, make) => {
               fs.writeFileSync(
                  path.join(tempDir, "m.malloy"),
                  [0, 1, 2]
                     .map(
                        (i) => `source: s${i} is duckdb.table('killed_t${i}')`,
                     )
                     .join("\n") + "\n",
               );
               const { duckdb, load, tearDown } = await setUp(() =>
                  Promise.resolve(),
               );
               duckdb.fetchSchemaForTables = async (tables) => ({
                  schemas: {},
                  errors: Object.fromEntries(
                     Object.entries(tables).map(([key, p]) => [
                        key,
                        p.endsWith("t0") ? `${KILLER}` : make().message,
                     ]),
                  ),
               });
               try {
                  const outcome = await loadOutcomeOrThrow(load(false)).then(
                     (ok) => ({ ok }),
                     (err: unknown) => ({ err }),
                  );
                  expect((outcome as { err?: unknown }).err).toBeUndefined();
                  const { models } = (
                     outcome as {
                        ok: { models: { compilationError?: unknown }[] };
                     }
                  ).ok;
                  expect(models.map((m) => m.compilationError)).toEqual([
                     expect.anything(),
                  ]);
               } finally {
                  await tearDown();
               }
            },
            30_000,
         );

         /** The error a load settles with when m0's read answers `firstMessage` and, once the job has logged `firstLogged` for it, m1's read answers `secondMessage`. */
         async function loadWithReadsInOrder(
            firstMessage: string,
            firstLogged: string,
            secondMessage: string,
         ): Promise<unknown> {
            for (const i of [0, 1]) {
               fs.writeFileSync(
                  path.join(tempDir, `m${i}.malloy`),
                  `source: s${i} is duckdb.table('ordered_t${i}')\n`,
               );
            }
            const { duckdb, load, tearDown } = await setUp(() =>
               Promise.resolve(),
            );
            // Both reads are in flight at once; m1's answers the fatal error only once m0's refusal has been recorded on the job, which the pool logs as it sets it.
            const { logger } = await import("../../../logger");
            let recorded!: () => void;
            const refusalRecorded = new Promise<void>((r) => (recorded = r));
            const warn = spyOn(logger, "warn").mockImplementation(((
               message: unknown,
            ) => {
               if (String(message).includes(firstLogged)) recorded();
               return logger;
            }) as never);
            let m1Called!: () => void;
            const m1Asked = new Promise<void>((r) => (m1Called = r));
            duckdb.fetchSchemaForTables = async (tables) => {
               const keys = Object.keys(tables);
               const first = Object.values(tables)[0] === "ordered_t0";
               if (first) {
                  await m1Asked;
               } else {
                  m1Called();
                  await refusalRecorded;
               }
               const message = first ? firstMessage : secondMessage;
               return {
                  schemas: {},
                  errors: Object.fromEntries(keys.map((k) => [k, message])),
               };
            };
            try {
               return await loadOutcomeOrThrow(load(false)).then(
                  () => undefined,
                  (e: unknown) => e,
               );
            } finally {
               warn.mockRestore();
               await tearDown();
            }
         }

         it.each([
            [
               "a refusal",
               new DuckDBInstanceReplacingError().message,
               "its connection refused a read",
            ],
            ["a busy refusal", BUSY, "its database is busy"],
         ])(
            "a fatal read takes back %s an earlier read set",
            async (_name, earlier, logged) => {
               expect(
                  await loadWithReadsInOrder(earlier, logged, KILLER),
               ).toBeUndefined();
            },
            30_000,
         );

         it("keeps the compile error when the siblings of the fatal read report a busy database", async () => {
            fs.writeFileSync(
               path.join(tempDir, "m.malloy"),
               [0, 1, 2]
                  .map((i) => `source: s${i} is duckdb.table('busy_t${i}')`)
                  .join("\n") + "\n",
            );
            const { duckdb, load, tearDown } = await setUp(() =>
               Promise.resolve(),
            );
            duckdb.fetchSchemaForTables = async (tables) => ({
               schemas: {},
               errors: Object.fromEntries(
                  Object.entries(tables).map(([key, p]) => [
                     key,
                     p.endsWith("t0") ? KILLER : BUSY,
                  ]),
               ),
            });
            try {
               const err = await loadOutcomeOrThrow(load(false)).then(
                  () => undefined,
                  (e: unknown) => e,
               );
               expect(err).toBeUndefined();
            } finally {
               await tearDown();
            }
         }, 30_000);

         it("settles with the first refusal of a file's read, reading no table past it (#2162)", async () => {
            fs.writeFileSync(
               path.join(tempDir, "m.malloy"),
               [0, 1]
                  .map((i) => `source: s${i} is duckdb.table('lost_t${i}')`)
                  .join("\n") + "\n",
            );
            const { duckdb, load, tearDown } = await setUp(() =>
               Promise.resolve(),
            );
            // Read one table at a time, so the read stops at the first
            // refusal; a later read that reports the instance lost still
            // outranks it (the test below).
            const read: string[] = [];
            duckdb.fetchSchemaForTables = async (tables) => {
               read.push(...Object.values(tables));
               return {
                  schemas: {},
                  errors: Object.fromEntries(
                     Object.entries(tables).map(([key, p]) => [
                        key,
                        p.endsWith("t0")
                           ? new DuckDBInstanceReplacingError().message
                           : new DuckDBInstanceUnrecoverableError().message,
                     ]),
                  ),
               };
            };
            try {
               const err = await loadOutcomeOrThrow(load(false)).then(
                  () => undefined,
                  (e: unknown) => e,
               );
               expect(err).toBeInstanceOf(DuckDBInstanceReplacingError);
               expect(read).toEqual(["lost_t0"]);
            } finally {
               await tearDown();
            }
         }, 30_000);

         it("settles unrecoverable when a read answers it after another reported the instance replaced", async () => {
            expect(
               await loadWithReadsInOrder(
                  new DuckDBInstanceReplacingError().message,
                  "its connection refused a read",
                  new DuckDBInstanceUnrecoverableError().message,
               ),
            ).toBeInstanceOf(DuckDBInstanceUnrecoverableError);
         }, 30_000);

         it("does not mark the job for another database's text that starts like the fatal error", async () => {
            fs.writeFileSync(
               path.join(tempDir, "m.malloy"),
               [0, 1, 2]
                  .map((i) => `source: s${i} is duckdb.table('other_t${i}')`)
                  .join("\n") + "\n",
            );
            const { duckdb, load, tearDown } = await setUp(() =>
               Promise.resolve(),
            );
            // A Postgres function that RAISEs the words, behind the prefix its schema read adds.
            duckdb.fetchSchemaForTables = async (tables) => ({
               schemas: {},
               errors: Object.fromEntries(
                  Object.entries(tables).map(([key, p]) => [
                     key,
                     p.endsWith("t0")
                        ? "Error fetching schema for other_t0: INTERNAL Error: raised by the table's own function"
                        : new DuckDBInstanceReplacingError().message,
                  ]),
               ),
            });
            try {
               const err = await loadOutcomeOrThrow(load(false)).then(
                  () => undefined,
                  (e: unknown) => e,
               );
               expect(err).toBeInstanceOf(DuckDBInstanceReplacingError);
            } finally {
               await tearDown();
            }
         }, 30_000);

         it("reaches the pool from DuckDB's own table and SQL reads without a prefix", async () => {
            const { duckdb, tearDown } = await setUp(() => Promise.resolve());
            try {
               const table = await duckdb.fetchSchemaForTables(
                  { k: "no_such_table" },
                  {},
               );
               const sql = await duckdb.fetchSchemaForSQLStruct(
                  { selectStr: "select * from no_such_table" } as never,
                  {},
               );
               expect(table.errors.k).toMatch(/^Catalog Error: /);
               expect((sql as { error: string }).error).toMatch(
                  /^Catalog Error: /,
               );
            } finally {
               await tearDown();
            }
         }, 30_000);
      });

      it("keeps a table that merely quotes a refusal's words a compile error", async () => {
         const quoted = `Catalog Error: Table with name "${new DuckDBInstanceReplacingError().message}" does not exist`;
         const { outcome } = await loadRefused(quoted, Infinity);
         expect("ok" in outcome).toBe(true);
      }, 30_000);
   });

   it("stops a load on a dropped session once its retries are spent, as a transient 503 its caller retries", async () => {
      const { outcome, reads } = await loadRefused(
         "Error fetching schema for refused: Connection terminated unexpectedly",
         Infinity,
      );
      // Not a compile error: the package may be fine. Its caller retries
      // the load up to a cap, then reports it with its last error, so a
      // misconfigured host still surfaces.
      const err = (outcome as { err?: unknown }).err;
      expect(err).toBeInstanceOf(DatabaseBusyError);
      expect((err as DatabaseBusyError).detail).toContain(
         "Connection terminated unexpectedly",
      );
      expect(Math.max(...reads.values())).toBe(4);
   }, 30_000);

   it("stops a load on a refused connect at once, as a transient 503", async () => {
      const { outcome, reads } = await loadRefused(
         "Error fetching schema for refused: connect ECONNREFUSED 127.0.0.1:1",
         Infinity,
      );
      expect((outcome as { err?: unknown }).err).toBeInstanceOf(
         DatabaseBusyError,
      );
      expect(Math.max(...reads.values())).toBe(1);
   }, 30_000);

   it("still fails a refused login as a compile error, not as transient", async () => {
      const { outcome } = await loadRefused(
         'Error fetching schema for refused: password authentication failed for user "u"',
         Infinity,
      );
      expect("ok" in outcome).toBe(true);
   }, 30_000);

   it("still fails a load whose table is missing as a compile error, not as a busy database", async () => {
      fs.writeFileSync(
         path.join(tempDir, "gone.malloy"),
         `source: gone is duckdb.table('no_such_table_here')\n`,
      );
      const { load, tearDown } = await setUp(() => Promise.resolve());
      try {
         const outcome = await loadOutcomeOrThrow(load(false));
         expect(outcome.models[0].compilationError?.message).toContain(
            "no_such_table_here",
         );
      } finally {
         await tearDown();
      }
   });

   /** Every table read in `tables` answered as a database with no free session answers it. */
   const busyAnswer = (tables: Record<string, string>) => ({
      schemas: {},
      errors: Object.fromEntries(
         Object.keys(tables).map((key) => [
            key,
            "Connection 'duckdb' has no free database session: this server opens at most 10 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.",
         ]),
      ),
   });

   it("settles a load stopped by a busy database only once its worker is done with the job", async () => {
      // The caller's cleanup (closing the package's connections, removing its
      // directory) runs when the load settles. One model's read answers busy
      // while another's is still in flight: settling then would close the
      // connections that read, and the rest of the compile, still use.
      fs.writeFileSync(
         path.join(tempDir, "busy.malloy"),
         `source: b is duckdb.table('busy_now_t')\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "held.malloy"),
         `source: h is duckdb.table('held_read_t')\n`,
      );
      let heldArrived!: () => void;
      const heldIsIn = new Promise<void>((r) => (heldArrived = r));
      let releaseHeld!: () => void;
      const held = new Promise<void>((r) => (releaseHeld = r));
      const { duckdb, load, tearDown } = await setUp(() => Promise.resolve(), {
         jobTimeoutMs: 60_000,
      });
      const realFetch = duckdb.fetchSchemaForTables;
      duckdb.fetchSchemaForTables = async (tables, fetchOptions) => {
         const paths = Object.values(tables);
         if (paths.includes("busy_now_t")) {
            // Answer busy only once the other read is in flight.
            await heldIsIn;
            return busyAnswer(tables);
         }
         if (paths.includes("held_read_t")) {
            heldArrived();
            await held;
         }
         return realFetch(tables, fetchOptions);
      };
      try {
         await duckdb.runSQL(
            "create or replace table held_read_t as select 1 as a",
         );
         let settled = false;
         const outcome = loadOutcomeOrThrow(load(false))
            .then(
               () => undefined,
               (err: unknown) => err,
            )
            .finally(() => {
               settled = true;
            });
         await heldIsIn;
         await sleep(500);
         expect(settled).toBe(false);
         releaseHeld();
         expect(await outcome).toBeInstanceOf(DatabaseBusyError);
      } finally {
         releaseHeld();
         duckdb.fetchSchemaForTables = realFetch;
         await tearDown();
      }
   }, 30_000);

   it("answers a busy load's later schema reads without asking the database", async () => {
      // `importer` asks for its own table only once `base` has compiled, and
      // `base`'s read is held until the busy answer is out: so `after_t` is
      // asked for after the load is known to be busy, and must not reach the
      // database.
      fs.writeFileSync(
         path.join(tempDir, "busy.malloy"),
         `source: b is duckdb.table('busy_first_t')\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: base is duckdb.table('base_t')\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "importer.malloy"),
         `import "base.malloy"\nsource: mine is duckdb.table('after_t')\n`,
      );
      let busyIsOut!: () => void;
      const busyAnswered = new Promise<void>((r) => (busyIsOut = r));
      const lateReads: string[][] = [];
      const { duckdb, load, tearDown } = await setUp(() => Promise.resolve(), {
         jobTimeoutMs: 60_000,
      });
      const realFetch = duckdb.fetchSchemaForTables;
      duckdb.fetchSchemaForTables = async (tables, fetchOptions) => {
         const paths = Object.values(tables);
         if (paths.includes("busy_first_t")) {
            setTimeout(busyIsOut, 200);
            return busyAnswer(tables);
         }
         if (paths.includes("base_t")) await busyAnswered;
         if (paths.includes("after_t")) lateReads.push(paths);
         return realFetch(tables, fetchOptions);
      };
      try {
         await duckdb.runSQL("create or replace table base_t as select 1 as a");
         await duckdb.runSQL(
            "create or replace table after_t as select 1 as b",
         );
         const error = await loadOutcomeOrThrow(load(false)).then(
            () => undefined,
            (err: unknown) => err,
         );
         expect(error).toBeInstanceOf(DatabaseBusyError);
         expect(lateReads).toEqual([]);
      } finally {
         duckdb.fetchSchemaForTables = realFetch;
         await tearDown();
      }
   }, 30_000);

   it("stops a load at a .sql() source's busy schema read with a 503, not a compile error", async () => {
      fs.writeFileSync(
         path.join(tempDir, "q.malloy"),
         `source: q is duckdb.sql("select 1 as a")\n`,
      );
      const { duckdb, load, tearDown } = await setUp(() => Promise.resolve(), {
         jobTimeoutMs: 60_000,
      });
      const realSql = duckdb.fetchSchemaForSQLStruct;
      duckdb.fetchSchemaForSQLStruct = async () => ({
         error: 'too many connections for role "reader"',
      });
      try {
         const error = await loadOutcomeOrThrow(load(false)).then(
            () => undefined,
            (err: unknown) => err,
         );
         expect(error).toBeInstanceOf(DatabaseBusyError);
         expect((error as Error).message).toContain(
            'too many connections for role "reader"',
         );
      } finally {
         duckdb.fetchSchemaForSQLStruct = realSql;
         await tearDown();
      }
   }, 30_000);

   it("answers a busy load's later .sql() schema reads without asking the database", async () => {
      // As for a table read: `importer`'s .sql() source is asked for only
      // once `base` has compiled, and `base`'s read is held until the busy
      // answer is out, so the .sql() read must not reach the database.
      fs.writeFileSync(
         path.join(tempDir, "busy.malloy"),
         `source: b is duckdb.table('busy_sql_first_t')\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: base is duckdb.table('sql_base_t')\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "importer.malloy"),
         `import "base.malloy"\nsource: mine is duckdb.sql("select 2 as late_sql")\n`,
      );
      let busyIsOut!: () => void;
      const busyAnswered = new Promise<void>((r) => (busyIsOut = r));
      const lateSqlReads: string[] = [];
      const { duckdb, load, tearDown } = await setUp(() => Promise.resolve(), {
         jobTimeoutMs: 60_000,
      });
      const realFetch = duckdb.fetchSchemaForTables;
      const realSql = duckdb.fetchSchemaForSQLStruct.bind(duckdb);
      duckdb.fetchSchemaForTables = async (tables, fetchOptions) => {
         const paths = Object.values(tables);
         if (paths.includes("busy_sql_first_t")) {
            setTimeout(busyIsOut, 200);
            return busyAnswer(tables);
         }
         if (paths.includes("sql_base_t")) await busyAnswered;
         return realFetch(tables, fetchOptions);
      };
      duckdb.fetchSchemaForSQLStruct = async (sentence, fetchOptions) => {
         if (sentence.selectStr.includes("late_sql")) {
            lateSqlReads.push(sentence.selectStr);
         }
         return realSql(sentence, fetchOptions);
      };
      try {
         await duckdb.runSQL(
            "create or replace table sql_base_t as select 1 as a",
         );
         const error = await loadOutcomeOrThrow(load(false)).then(
            () => undefined,
            (err: unknown) => err,
         );
         expect(error).toBeInstanceOf(DatabaseBusyError);
         expect(lateSqlReads).toEqual([]);
      } finally {
         duckdb.fetchSchemaForTables = realFetch;
         duckdb.fetchSchemaForSQLStruct = realSql;
         await tearDown();
      }
   }, 30_000);

   it("answers a schema fetch that outlives its job's timeout without ending the process", async () => {
      // The answer reaches a worker the timeout has terminated. Under Bun 1.3
      // posting to it throws, and an unhandled throw there ends the process,
      // this test run included.
      fs.writeFileSync(
         path.join(tempDir, "late.malloy"),
         `source: late is duckdb.table('late_t')\n`,
      );
      // The held fetch outlasts the timeout by a wide margin, and the timeout
      // leaves the healthy load below room to start a fresh worker on a slow
      // runner: at 250ms it timed out on Windows CI.
      const { duckdb, load, tearDown } = await setUp(
         (tables) =>
            tables.includes("late_t") ? sleep(4000) : Promise.resolve(),
         { jobTimeoutMs: 1500 },
      );
      try {
         await duckdb.runSQL("create or replace table late_t as select 1 as a");
         await expect(load(false)).rejects.toThrow(
            /ran past twice packageLoad\.jobTimeoutMs/,
         );
         // Past the moment the held fetch answers.
         await sleep(4000);
         fs.rmSync(path.join(tempDir, "late.malloy"));
         fs.writeFileSync(
            path.join(tempDir, "fine.malloy"),
            `source: fine is duckdb.sql("select 1 as a")\n`,
         );
         const outcome = await load(false);
         expect(outcome.models.map((m) => m.modelPath)).toEqual([
            "fine.malloy",
         ]);
      } finally {
         await tearDown();
      }
   });

   it("fails a job past twice its compile budget with a 504 PACKAGE_LOAD_TIMEOUT, not a retryable 503", async () => {
      fs.writeFileSync(
         path.join(tempDir, "stuck.malloy"),
         `source: stuck is duckdb.table('never_answered')\n`,
      );
      const { load, tearDown } = await setUp(
         (tables) =>
            tables.includes("never_answered")
               ? new Promise<void>(() => {})
               : Promise.resolve(),
         { jobTimeoutMs: 1500 },
      );
      try {
         const failure = await loadOutcomeOrThrow(load(false)).catch(
            (error: unknown) => error,
         );
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
         expect((failure as PackageLoadTimeoutError).setting).toBe(
            "packageLoad.jobTimeoutMs",
         );
         expect((failure as PackageLoadTimeoutError).phase).toBe("compiling");
         const answered = internalErrorToHttpError(failure as Error, {
            log: false,
         });
         expect(answered.status).toBe(504);
         expect(answered.json.reason).toBe("PACKAGE_LOAD_TIMEOUT");
         expect(answered.headers?.["Retry-After"]).toBeUndefined();
      } finally {
         await tearDown();
      }
   });

   it("cancels a job's schema reads when its compile limit stops it, with no load deadline in force", async () => {
      fs.writeFileSync(
         path.join(tempDir, "stuck.malloy"),
         `source: stuck is duckdb.table('never_answered')\n`,
      );
      let read: AbortSignal | undefined;
      let readStarted!: () => void;
      const reading = new Promise<void>((r) => (readStarted = r));
      const { load, pool, tearDown } = await setUp(
         (tables) => {
            if (!tables.includes("never_answered")) return Promise.resolve();
            read = currentSessionScope()?.signal;
            readStarted();
            return new Promise<void>(() => {});
         },
         { jobTimeoutMs: 1500 },
      );
      // The limit stops the job only once the job is waiting on the read: on
      // a loaded machine the worker can take longer than the limit to reach
      // it, and a job stopped before it reads has nothing to cancel. A job
      // that never reads fails on the test's timeout: the failure is caught
      // as a value, because Bun does not time out a test awaiting
      // `.rejects` on a promise that never settles.
      const internals = pool as unknown as {
         handleJobTimeout: (...args: unknown[]) => void;
      };
      const reachLimit = internals.handleJobTimeout.bind(pool);
      internals.handleJobTimeout = (...args) =>
         void reading.then(() => reachLimit(...args));
      try {
         const failure = await load(false).catch((error: unknown) => error);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
         // The read the job was waiting on is cancelled, so a Postgres
         // statement behind it would be cancelled on the database.
         expect(read).toBeDefined();
         expect(read!.aborted).toBe(true);
      } finally {
         await tearDown();
      }
   }, 30_000);

   it("answers a job its limit stopped with the timeout, though one of its reads was refused as busy before", async () => {
      fs.writeFileSync(
         path.join(tempDir, "m0.malloy"),
         `source: s0 is duckdb.table('hang_t')\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "m1.malloy"),
         `source: s1 is duckdb.table('busy_t')\n`,
      );
      const busy =
         "Connection 'duckdb' has no free database session: this server opens at most 10 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.";
      const { duckdb, load, tearDown } = await setUp(() => Promise.resolve(), {
         jobTimeoutMs: 1500,
      });
      const realFetch = duckdb.fetchSchemaForTables;
      let busyAnswered = false;
      let hangAsked!: () => void;
      const hanging = new Promise<void>((r) => (hangAsked = r));
      // One read never answers; the other is refused as busy, only once the
      // first is out (a refusal answers every later read of the job at once).
      duckdb.fetchSchemaForTables = async (tables) => {
         if (Object.values(tables).includes("hang_t")) {
            hangAsked();
            return new Promise(() => {});
         }
         await hanging;
         busyAnswered = true;
         return {
            schemas: {},
            errors: Object.fromEntries(
               Object.keys(tables).map((key) => [key, busy]),
            ),
         };
      };
      try {
         const failure = await load(false).catch((error: unknown) => error);
         expect(busyAnswered).toBe(true);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      } finally {
         duckdb.fetchSchemaForTables = realFetch;
         await tearDown();
      }
   });

   it("stops a job at its load's deadline when that comes before twice the compile budget", async () => {
      fs.writeFileSync(
         path.join(tempDir, "stuck.malloy"),
         `source: stuck is duckdb.table('never_answered')\n`,
      );
      const { load, tearDown } = await setUp(
         (tables) =>
            tables.includes("never_answered")
               ? new Promise<void>(() => {})
               : Promise.resolve(),
         { jobTimeoutMs: 600_000 },
      );
      const settings = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "3000" },
      });
      try {
         const failure = await withPackageLoadDeadline("pkg", () =>
            load(false),
         ).catch((error: unknown) => error);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
         expect((failure as PackageLoadTimeoutError).setting).toBe(
            "packageLoad.timeoutMs",
         );
         expect((failure as PackageLoadTimeoutError).phase).toBe("compiling");
      } finally {
         settings.restore();
         await tearDown();
      }
   });

   it("terminates a running job when its load is cancelled, answers its schema reads under the load's signal, and serves the next load on a new worker", async () => {
      const stuckPath = path.join(tempDir, "stuck.malloy");
      fs.writeFileSync(
         stuckPath,
         `source: stuck is duckdb.table('never_answered')\n`,
      );
      const signals: (AbortSignal | undefined)[] = [];
      let asked!: () => void;
      const reading = new Promise<void>((r) => (asked = r));
      const { load, tearDown } = await setUp((tables) => {
         if (!tables.includes("never_answered")) return Promise.resolve();
         signals.push(currentSessionScope()?.signal);
         asked();
         return new Promise<void>(() => {});
      });
      const controller = new AbortController();
      const why = new Error("client disconnected");
      try {
         const loading = withPackageLoadDeadline("pkg", () => load(false), {
            disconnect: controller.signal,
         });
         await reading;
         // The worker's read ran under the load's signal, so a Postgres
         // statement it sent would be cancelled with it.
         expect(signals).toHaveLength(1);
         expect(signals[0]).toBeDefined();
         expect(signals[0]!.aborted).toBe(false);
         controller.abort(why);
         await expect(loading).rejects.toBe(why);
         expect(signals[0]!.aborted).toBe(true);
         // No orphan: the worker that ran it is stopped, and the next load
         // gets another one.
         fs.rmSync(stuckPath);
         fs.writeFileSync(
            path.join(tempDir, "fine.malloy"),
            `source: fine is duckdb.sql("select 1 as a")\n`,
         );
         const outcome = await load(false);
         expect(outcome.models.map((m) => m.modelPath)).toEqual([
            "fine.malloy",
         ]);
      } finally {
         await tearDown();
      }
   });

   it("takes a queued job off the queue when its load is cancelled, before any worker runs it", async () => {
      fs.writeFileSync(
         path.join(tempDir, "stuck.malloy"),
         `source: stuck is duckdb.table('never_answered')\n`,
      );
      let asked!: () => void;
      const reading = new Promise<void>((r) => (asked = r));
      const { load, pool, tableFetches, tearDown } = await setUp((tables) => {
         if (!tables.includes("never_answered")) return Promise.resolve();
         asked();
         return new Promise<void>(() => {});
      });
      const queue = (pool as unknown as { queue: unknown[] }).queue;
      const first = new AbortController();
      const second = new AbortController();
      try {
         // The pool's one worker is busy with the first load.
         const running = withPackageLoadDeadline("pkg", () => load(false), {
            disconnect: first.signal,
         });
         running.catch(() => undefined);
         await reading;
         const queued = withPackageLoadDeadline("pkg", () => load(false), {
            disconnect: second.signal,
         });
         // Queued behind the busy worker.
         while (queue.length === 0) await sleep(10);
         const why = new Error("client disconnected");
         second.abort(why);
         await expect(queued).rejects.toBe(why);
         // Taken off the queue while the worker is still busy, not skipped
         // later when a worker frees.
         expect(queue).toHaveLength(0);
         // It never reached a worker: only the first load read a table.
         expect(tableFetches).toHaveLength(1);
         first.abort(new Error("done"));
         await expect(running).rejects.toThrow("done");
      } finally {
         await tearDown();
      }
   });

   it("loads every package of a boot queue deeper than the deadline: a load nobody waits on starts it at dispatch", async () => {
      // Each load waits 700 ms on its own read of the table (no worker cache,
      // no refresh to share): four queued behind the one worker take about
      // 2.8 s, so the last ones wait past the 1.5 s deadline before a
      // worker takes them.
      fs.writeFileSync(
         path.join(tempDir, "slow.malloy"),
         `source: slow is duckdb.table('slow_t')\n`,
      );
      const settings = installSettings({
         env: {
            PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "1500",
            PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0",
         },
      });
      const { duckdb, load, tableFetches, tearDown } = await setUp(
         (tables) =>
            tables.includes("slow_t") ? sleep(700) : Promise.resolve(),
         { jobTimeoutMs: 600_000 },
      );
      try {
         await duckdb.runSQL("create or replace table slow_t as select 1 as a");
         // Warm the worker, so its start does not count against any load.
         await load(false);
         const reads = () =>
            tableFetches.filter((t) => t.includes("slow_t")).length;
         const before = reads();
         const started = performance.now();
         const outcomes = await Promise.all(
            [1, 2, 3, 4].map(() =>
               withPackageLoadDeadline("pkg", () => load(false)),
            ),
         );
         // Every load read the table itself, one after another, so the
         // last waited in the queue past its 1.5 s from the start.
         expect(reads() - before).toBe(4);
         expect(performance.now() - started).toBeGreaterThan(2000);
         for (const outcome of outcomes) {
            expect(outcome.models.map((m) => m.compilationError)).toEqual([
               undefined,
            ]);
         }
      } finally {
         settings.restore();
         await tearDown();
      }
   });

   it("counts a request load's wait for a worker against its deadline", async () => {
      fs.writeFileSync(
         path.join(tempDir, "stuck.malloy"),
         `source: stuck is duckdb.table('held_t')\n`,
      );
      let release!: () => void;
      const held = new Promise<void>((r) => (release = r));
      let asked!: () => void;
      const reading = new Promise<void>((r) => (asked = r));
      const { duckdb, load, tableFetches, tearDown } = await setUp((tables) => {
         if (!tables.includes("held_t")) return Promise.resolve();
         asked();
         return held;
      });
      const settings = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "800" },
      });
      try {
         await duckdb.runSQL("create or replace table held_t as select 1 as a");
         // The one worker is busy with a job outside any load's deadline.
         const running = load(false);
         await reading;
         // A publish or reload request queued behind it.
         const failure = await withPackageLoadDeadline(
            "pkg",
            () => load(false),
            { startedAt: performance.now() },
         ).catch((error: unknown) => error);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
         expect((failure as PackageLoadTimeoutError).phase).toBe(
            "waiting for a package-load worker",
         );
         expect(tableFetches).toHaveLength(1);
         release();
         await expect(running).resolves.toBeDefined();
      } finally {
         settings.restore();
         release();
         await tearDown();
      }
   });

   it("sends a load retried after a timeout to a new worker, not to the one that timed out", async () => {
      fs.writeFileSync(
         path.join(tempDir, "good.malloy"),
         `source: good is duckdb.sql("select 1 as a")\n`,
      );
      const stuckPath = path.join(tempDir, "stuck.malloy");
      fs.writeFileSync(
         stuckPath,
         `source: stuck is duckdb.table('never_answered')\n`,
      );
      const { load, tearDown } = await setUp(
         (tables) =>
            tables.includes("never_answered")
               ? new Promise<void>(() => {})
               : Promise.resolve(),
         // The retried load starts a fresh worker inside this budget; 500ms
         // was not enough on Windows CI.
         { jobTimeoutMs: 3000 },
      );
      try {
         // Retried as soon as the timeout is reported, while the worker that
         // timed out is still exiting.
         const retried = load(false).then(
            () => {
               throw new Error("The first load should have timed out");
            },
            (error: Error) => {
               expect(error.message).toMatch(
                  /ran past twice packageLoad\.jobTimeoutMs/,
               );
               fs.rmSync(stuckPath);
               return load(false);
            },
         );
         const outcome = await retried;
         expect(outcome.models.map((m) => m.modelPath)).toEqual([
            "good.malloy",
         ]);
      } finally {
         await tearDown();
      }
   });
});

describe("handleWorkerLog", () => {
   it("keeps an entry's fields when its message reads like a format string", async () => {
      const { logger } = await import("../../../logger");
      const write = spyOn(logger, "write");
      try {
         handleWorkerLog({
            type: "log",
            jobId: "job-1",
            packagePath: "/pkg",
            level: "warn",
            message: "Persist annotation issue near '%smith%'",
            meta: { modelPath: "m.malloy" },
         });
         expect(write.mock.calls[0]?.[0]).toMatchObject({
            message: "Persist annotation issue near '%smith%'",
            packagePath: "/pkg",
            modelPath: "m.malloy",
         });
      } finally {
         write.mockRestore();
      }
   });
});

describe("PackageLoadPool (dispatch)", () => {
   it("spreads a burst of loads across workers that are still starting", async () => {
      const pool = new PackageLoadPool(
         3,
         new URL("./test_fixtures/slow_ready_worker.ts", import.meta.url),
      );
      try {
         const { MalloyConfig } = await import("@malloydata/malloy");
         const outcomes = await Promise.all(
            [1, 2, 3].map((n) =>
               pool.loadPackage({
                  packagePath: `/nowhere/pkg-${n}`,
                  packageName: `pkg-${n}`,
                  environmentName: "env",
                  malloyConfig: new MalloyConfig({ connections: {} }),
                  defaultConnectionName: "duckdb",
               }),
            ),
         );
         expect(pool.size).toBe(3);
         expect(new Set(outcomes.map((o) => o.packageMetadata.name)).size).toBe(
            3,
         );
      } finally {
         await pool.shutdown();
      }
   });
});

describe("PackageLoadPool (stopped workers)", () => {
   it("sends the loads queued behind a worker that fails to start to a new worker", async () => {
      const marker = failsFirstStartMarker();
      fs.rmSync(marker, { force: true });
      const pool = new PackageLoadPool(
         1,
         new URL(
            "./test_fixtures/fails_first_start_worker.ts",
            import.meta.url,
         ),
      );
      try {
         const { MalloyConfig } = await import("@malloydata/malloy");
         const results = await Promise.allSettled(
            [1, 2, 3].map((n) =>
               pool.loadPackage({
                  packagePath: `/nowhere/pkg-${n}`,
                  packageName: `pkg-${n}`,
                  environmentName: "env",
                  malloyConfig: new MalloyConfig({ connections: {} }),
                  defaultConnectionName: "duckdb",
               }),
            ),
         );
         // The load waiting on the failed worker fails with it; the two
         // queued behind it are served by its replacement.
         expect(results.map((r) => r.status)).toEqual([
            "rejected",
            "fulfilled",
            "fulfilled",
         ]);
      } finally {
         await pool.shutdown();
         fs.rmSync(marker, { force: true });
      }
   });

   it("drops an answer to a worker that has stopped rather than throwing", async () => {
      const pool = new PackageLoadPool(1);
      const post = (
         pool as unknown as {
            postToWorker: (pw: unknown, message: unknown) => void;
         }
      ).postToWorker.bind(pool);
      try {
         const terminated = {
            id: 1,
            exited: false,
            worker: {
               postMessage: () => {
                  throw new Error("Worker has been terminated");
               },
            },
         };
         expect(() => post(terminated, { type: "rpc-error" })).not.toThrow();
         let posted = 0;
         post(
            { id: 2, exited: true, worker: { postMessage: () => posted++ } },
            { type: "rpc-error" },
         );
         expect(posted).toBe(0);
      } finally {
         await pool.shutdown();
      }
   });
});

describe("PackageLoadPool (shutdown)", () => {
   it("rejects loadPackage() after shutdown()", async () => {
      const { MalloyConfig } = await import("@malloydata/malloy");
      const pool = new PackageLoadPool(1);
      await pool.shutdown();
      await expect(
         pool.loadPackage({
            packagePath: "/tmp/nowhere",
            packageName: "nowhere",
            environmentName: "env",
            malloyConfig: new MalloyConfig({ connections: {} }),
            defaultConnectionName: "duckdb",
         }),
      ).rejects.toThrow("shutting down");
   });
});

describe("PackageLoadPool.stopIdleWorkers", () => {
   // A stand-in that takes 200 ms to start and 50 ms a load, and answers with
   // its own thread id as the package name.
   const SLOW = new URL(
      "./test_fixtures/slow_ready_worker.ts",
      import.meta.url,
   );
   let pool: PackageLoadPool;
   let info: ReturnType<typeof spyOn<typeof logger, "info">>;
   let warn: ReturnType<typeof spyOn<typeof logger, "warn">>;

   const open = (size: number) => (pool = new PackageLoadPool(size, SLOW));
   async function load(packageName = "p", signal?: AbortSignal) {
      const { MalloyConfig } = await import("@malloydata/malloy");
      const outcome = await pool.loadPackage({
         packagePath: `/nowhere/${packageName}`,
         packageName,
         environmentName: "env",
         malloyConfig: new MalloyConfig({ connections: {} }),
         defaultConnectionName: "duckdb",
         ...(signal ? { signal } : {}),
      });
      return outcome.packageMetadata.name;
   }
   const workers = () =>
      (
         pool as unknown as {
            workers: {
               isReady: boolean;
               inFlight: Set<string>;
               worker: Worker;
            }[];
         }
      ).workers;
   async function until(met: () => boolean): Promise<void> {
      const end = Date.now() + 5_000;
      while (!met()) {
         if (Date.now() > end) throw new Error("never came");
         await new Promise((r) => setTimeout(r, 2));
      }
   }
   const said = (spy: typeof info | typeof warn, text: string) =>
      spy.mock.calls.filter(([m]) => String(m).includes(text));

   beforeEach(() => {
      info = spyOn(logger, "info");
      warn = spyOn(logger, "warn");
   });
   afterEach(async () => {
      await pool.shutdown();
      info.mockRestore();
      warn.mockRestore();
   });

   it("stops every idle worker, takes their heap off the gauge, and says so once, not as a fault", async () => {
      open(2);
      await Promise.all([load("a"), load("b")]);
      expect(pool.size).toBe(2);
      expect(await pool.workerHeapUsedBytes(2_000)).toBeGreaterThan(0);

      const began = performance.now();
      expect(await pool.stopIdleWorkers()).toBe(2);
      // It waits for the memory too, which comes after the exits.
      expect(performance.now() - began).toBeGreaterThan(450);
      expect(pool.size).toBe(0);
      expect(pool.lastWorkerHeapUsedBytes).toBe(0);
      expect(await pool.workerHeapUsedBytes()).toBe(0);
      const lines = said(info, "stopped 2 idle");
      expect(lines).toHaveLength(1);
      expect((lines[0] as unknown[])[1]).toEqual({ stoppedWorkers: 2 });
      expect(said(warn, "exited")).toEqual([]);

      // With none left there is nothing to stop, or to say.
      expect(await pool.stopIdleWorkers()).toBe(0);
      expect(said(info, "stopped")).toHaveLength(1);
   });

   it("starts a worker again for the next load, any number of times", async () => {
      open(1);
      const served = new Set<string | undefined>();
      for (let i = 0; i < 4; i++) {
         served.add(await load());
         expect(await pool.stopIdleWorkers()).toBe(1);
      }
      expect(served.size).toBe(4);
   });

   it("leaves a worker that is starting with its load, and one that runs a load", async () => {
      open(1);
      const loading = load();
      await until(() => pool.size === 1);
      expect(workers()[0]?.isReady).toBe(false);
      expect(await pool.stopIdleWorkers()).toBe(0);
      await until(() => workers()[0]?.isReady === true);
      expect(workers()[0]?.inFlight.size).toBe(1);
      expect(await pool.stopIdleWorkers()).toBe(0);
      expect(await loading).toStartWith("thread-");
      expect(pool.size).toBe(1);
   });

   it("leaves a starting worker whose load was cancelled until it is ready", async () => {
      open(1);
      const cancel = new AbortController();
      const loading = load("p", cancel.signal).catch((e: Error) => e.message);
      await until(() => pool.size === 1);
      cancel.abort(new Error("gone"));
      expect(await loading).toBe("gone");
      expect(await pool.stopIdleWorkers()).toBe(0);
      expect(pool.size).toBe(1);
      await until(
         () =>
            workers()[0]?.isReady === true && workers()[0]?.inFlight.size === 0,
      );
      expect(await pool.stopIdleWorkers()).toBe(1);
   });

   it("stops only the idle worker beside a busy one", async () => {
      open(2);
      await Promise.all([load("a"), load("b")]);
      const loading = load("c");
      await until(() => workers().some((w) => w.inFlight.size === 1));
      expect(await pool.stopIdleWorkers()).toBe(1);
      expect(await loading).toStartWith("thread-");
      expect(pool.size).toBe(1);
   });

   it("serves a load that comes at the moment of the stop, on either side of it", async () => {
      open(1);
      const first = await load();
      // Asked for just before: whichever takes the worker first, it is served.
      const before = load();
      const stopping = pool.stopIdleWorkers();
      // And while the stopped worker is still on its way out.
      const during = load();
      const [a, b] = await Promise.all([before, during, stopping]);
      expect(a).toStartWith("thread-");
      expect(b).toStartWith("thread-");
      expect(b).not.toBe(first);
      expect(pool.size).toBe(1);
      expect(said(warn, "exited")).toEqual([]);
   });

   it("closes during a stop, and stops nothing once closed", async () => {
      open(2);
      await Promise.all([load("a"), load("b")]);
      const posts = workers().map((w) => spyOn(w.worker, "postMessage"));
      const stopping = pool.stopIdleWorkers();
      const began = performance.now();
      await pool.shutdown();
      // Stopped already: a message to them could throw and fail the close.
      for (const post of posts) expect(post).not.toHaveBeenCalled();
      // Not the ten seconds a worker that will not exit is given.
      expect(performance.now() - began).toBeLessThan(5_000);
      expect(await stopping).toBe(2);
      expect(pool.size).toBe(0);
      expect(await pool.stopIdleWorkers()).toBe(0);
   });

   it("runs two jobs at once once told to, and keeps two workers", async () => {
      open(4);
      const busy = () => workers().filter((w) => w.inFlight.size > 0).length;
      const names = ["a", "b", "c", "d"];
      // Before it is told, as many run as it has workers.
      const four = Promise.all(names.map((name) => load(name)));
      await until(() => busy() === 4 && workers().every((w) => w.isReady));
      pool.jobsAfterReady();
      let most = 0;
      const later = names.map(async (name) => {
         const thread = await load(name);
         most = Math.max(most, busy());
         return thread;
      });
      // Those that ran go on, and nothing starts beside them.
      expect(busy()).toBe(4);
      const before = await four;
      expect(new Set(before).size).toBe(4);
      const after = new Set(await Promise.all(later));
      expect(after.size).toBeLessThanOrEqual(2);
      for (const thread of after) expect(before).toContain(thread);
      expect(most).toBeLessThanOrEqual(2);
      await until(() => pool.size === 2);
      expect(said(warn, "exited")).toEqual([]);
   });

   for (const [poolWorkers, set, atOnce] of [
      [1, undefined, 1],
      [2, undefined, 2],
      [4, undefined, 2],
      [4, 1, 1],
      [4, 3, 3],
      // Never more than the workers.
      [2, 5, 2],
   ] as const) {
      const jobs = set ? `packageLoad.jobsAfterReady ${set}` : "no setting";
      it(`runs ${atOnce} at once after ready with ${poolWorkers} worker(s) and ${jobs}, and says so`, async () => {
         open(poolWorkers);
         withSettings(
            set
               ? { env: { PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY: `${set}` } }
               : {},
            () => pool.jobsAfterReady(),
         );
         expect(
            said(info, "Package-load jobs after ready").map(
               (call) => (call as unknown[])[1],
            ),
         ).toEqual([{ jobsAtOnce: atOnce, workers: poolWorkers }]);
         let most = 0;
         const look = setInterval(() => {
            most = Math.max(
               most,
               workers().filter((w) => w.inFlight.size > 0).length,
            );
         }, 1);
         await Promise.all(
            ["a", "b", "c", "d", "e", "f"].map((name) => load(name)),
         );
         clearInterval(look);
         expect(most).toBe(atOnce);
         // The workers within the number stay, idle, for the next job.
         expect(pool.size).toBe(atOnce);
      });
   }

   it("gives workers that are starting their jobs when told to run two at once", async () => {
      open(3);
      const three = Promise.all([load("a"), load("b"), load("c")]);
      await until(() => workers().length === 3);
      expect(workers().every((w) => !w.isReady)).toBe(true);
      pool.jobsAfterReady();
      expect(new Set(await three).size).toBe(3);
      await until(() => pool.size === 2);
   });

   it("goes on with two jobs at once after some ran out of time", async () => {
      pool = new PackageLoadPool(4, SLOW, { jobTimeoutMs: 10 });
      pool.jobsAfterReady();
      let most = 0;
      const look = setInterval(() => {
         const busy = workers().filter((w) => w.inFlight.size > 0);
         most = Math.max(most, busy.length);
      }, 1);
      const names = await Promise.all(
         ["a", "b", "c", "d", "e"].map((name) =>
            load(name).catch((error: Error) => error.name),
         ),
      );
      clearInterval(look);
      expect(new Set(names)).toEqual(new Set(["PackageLoadTimeoutError"]));
      expect(most).toBe(2);
   });

   it("stops the idle workers past two at once when told to", async () => {
      open(4);
      await Promise.all([load("a"), load("b"), load("c"), load("d")]);
      pool.jobsAfterReady();
      await until(() => pool.size === 2);
      expect(await load("e")).toStartWith("thread-");
   });
});

describe("PackageLoadPool (protocol checks)", () => {
   let pool: PackageLoadPool;

   beforeAll(() => {
      pool = new PackageLoadPool(
         1,
         new URL("./test_fixtures/bad_result_worker.ts", import.meta.url),
      );
   });

   afterAll(async () => {
      await pool.shutdown();
   });

   async function load(packageName: string) {
      const { MalloyConfig } = await import("@malloydata/malloy");
      return pool.loadPackage({
         packagePath: `/nowhere/${packageName}`,
         packageName,
         environmentName: "env",
         malloyConfig: new MalloyConfig({ connections: {} }),
         defaultConnectionName: "duckdb",
      });
   }

   async function rejectionOf(job: Promise<unknown>): Promise<unknown> {
      return job.then(
         () => undefined,
         (e: unknown) => e,
      );
   }

   it("resolves a well-formed result on this protocol version unchanged", async () => {
      const outcome = await load("good");
      expect(outcome.packageMetadata.name).toBe("good");
      expect(outcome.models.map((m) => m.modelPath)).toEqual(["m.malloy"]);
   });

   it("rejects a result from a worker on another protocol version", async () => {
      const error = await rejectionOf(load("wrong-version"));
      expect(error).toBeInstanceOf(PackageLoadProtocolError);
      expect((error as Error).message).toContain(
         `protocol version ${PACKAGE_LOAD_PROTOCOL_VERSION + 1}, this server ${PACKAGE_LOAD_PROTOCOL_VERSION}`,
      );
   });

   it("rejects a result with no protocol version", async () => {
      await expect(load("no-version")).rejects.toThrow(
         /protocol version undefined/,
      );
   });

   it("rejects a result carrying a malformed model, naming the field", async () => {
      await expect(load("bad-model")).rejects.toThrow(
         /serialized model "m\.malloy" has sources of kind string; expected array/,
      );
   });

   it("keeps serving after a rejected result", async () => {
      await rejectionOf(load("bad-model"));
      const outcome = await load("good-again");
      expect(outcome.packageMetadata.name).toBe("good-again");
   });

   it("surfaces as an internal 500, not a retryable 503, through loadOutcomeOrThrow", async () => {
      const error = await rejectionOf(
         loadOutcomeOrThrow(load("wrong-version")),
      );
      expect(error).toBeInstanceOf(PackageLoadProtocolError);
      expect(
         internalErrorToHttpError(error as Error, { log: false }).status,
      ).toBe(500);
   });
});

// ──────────────────────────────────────────────────────────────────────
// A worker is never made inside a withoutMetrics scope
// ──────────────────────────────────────────────────────────────────────

describe("PackageLoadPool spawning inside withoutMetrics", () => {
   it("makes the worker outside the suppressed scope, so its later messages are metered (Node delivers them in its constructor's context)", async () => {
      const pool = new PackageLoadPool(1);
      const seen: boolean[] = [];
      const internals = pool as unknown as {
         spawnWorkerMetered: () => unknown;
         spawnWorker: () => unknown;
      };
      internals.spawnWorkerMetered = () => {
         seen.push(metricsAreSuppressed());
         return {};
      };
      await withoutMetrics(async () => {
         expect(metricsAreSuppressed()).toBe(true);
         internals.spawnWorker();
         expect(metricsAreSuppressed()).toBe(true);
      });
      expect(seen).toEqual([false]);
   });
});

describe("a job's cutoff", () => {
   it("is the earlier of twice the compile budget and the load's deadline, however long both are", () => {
      // Both past what one timer takes (2^31 - 1 ms): the job's comes first.
      expect(jobCutoffOf(0, 2_400_000_000, 3_000_000_000)).toEqual({
         at: 2_400_000_000,
         setting: "packageLoad.jobTimeoutMs",
      });
      expect(jobCutoffOf(0, 3_000_000_000, 2_400_000_000)).toEqual({
         at: 2_400_000_000,
         setting: "packageLoad.timeoutMs",
      });
      expect(jobCutoffOf(1000, 240_000, undefined)).toEqual({
         at: 241_000,
         setting: "packageLoad.jobTimeoutMs",
      });
   });
});

describe("a schema-for-tables request, read on the main thread one table at a time (#2162)", () => {
   const BUSY =
      "Connection 'pg' has no free database session: this server opens at most 10 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.";
   const REFUSED_AT_ONCE = "sorry, too many clients already";
   const TABLES = { t0: "s.t0", t1: "s.t1", t2: "s.t2", t3: "s.t3" };

   interface Answer {
      type: string;
      schemas?: Record<string, unknown>;
      errors?: Record<string, string>;
   }

   /**
    * The pool's own handler over a connection whose read of each table
    * `answer` decides, a schema or an error. Returns the reply, the tables
    * of each read the connection got, and the job.
    */
   async function ask(
      answer: (
         table: string,
         jobs: Map<string, unknown>,
      ) => { schema?: unknown; error?: string },
   ) {
      const pool = Object.create(PackageLoadPool.prototype) as {
         jobs: Map<string, unknown>;
         refusedReadRetry: RefusedReadRetry;
         postToWorker(pw: unknown, message: Answer): void;
         handleSchemaForTables(pw: unknown, msg: unknown): Promise<void>;
      };
      const reads: string[][] = [];
      const connection = {
         fetchSchemaForTables: async (tables: Record<string, string>) => {
            reads.push(Object.keys(tables));
            const schemas: Record<string, unknown> = {};
            const errors: Record<string, string> = {};
            for (const [key, p] of Object.entries(tables)) {
               const one = answer(p, pool.jobs);
               if (one.schema !== undefined) schemas[key] = one.schema;
               else errors[key] = one.error ?? "no answer";
            }
            return { schemas, errors };
         },
      };
      const job: {
         jobId: string;
         kind: string;
         pw: { id: number };
         connections: unknown;
         refusal?: unknown;
      } = {
         jobId: "job",
         kind: "load",
         pw: { id: 0 },
         connections: { lookupConnection: async () => connection },
      };
      pool.jobs = new Map([["job", job]]);
      pool.refusedReadRetry = {
         ...REFUSED_READ_RETRY,
         baseDelayMs: 1,
         maxDelayMs: 4,
      };
      const answers: Answer[] = [];
      pool.postToWorker = (_pw, message) => answers.push(message);
      await pool.handleSchemaForTables(
         { id: 0, exited: false },
         {
            type: "schema-for-tables",
            requestId: "r",
            jobId: "job",
            connectionName: "pg",
            tables: TABLES,
            options: {},
         },
      );
      expect(answers).toHaveLength(1);
      return { reply: answers[0], reads, job };
   }

   it("reads no table past the first busy one, answering the rest with the busy words, and keeps a table read before it", async () => {
      const { reply, reads, job } = await ask((table) =>
         table === "s.t0" ? { schema: { name: "t0" } } : { error: BUSY },
      );
      expect(reads).toEqual([["t0"], ["t1"]]);
      expect(job.refusal).toBeInstanceOf(DatabaseBusyError);
      expect(reply.schemas).toEqual({ t0: { name: "t0" } });
      expect(Object.keys(reply.errors ?? {}).sort()).toEqual([
         "t1",
         "t2",
         "t3",
      ]);
      for (const key of ["t2", "t3"]) {
         expect(reply.errors?.[key]).toContain("has no free database session");
      }
   });

   it("reads again only the tables the database refused at once, each on its own", async () => {
      const seen = new Map<string, number>();
      const { reply, reads, job } = await ask((table) => {
         const n = (seen.get(table) ?? 0) + 1;
         seen.set(table, n);
         return (table === "s.t1" || table === "s.t3") && n === 1
            ? { error: REFUSED_AT_ONCE }
            : { schema: { name: table } };
      });
      // A refusal at once is read again, not taken as busy on the spot; the
      // pass stops at it, and the retry reads on from it.
      expect(reads).toEqual([["t0"], ["t1"], ["t1"], ["t2"], ["t3"], ["t3"]]);
      expect(job.refusal).toBeUndefined();
      expect(reply.errors).toEqual({});
      expect(Object.keys(reply.schemas ?? {}).sort()).toEqual([
         "t0",
         "t1",
         "t2",
         "t3",
      ]);
   });

   it("reads only the first table of a database that refuses every read at once, four times, then calls it busy", async () => {
      const { reply, reads, job } = await ask(() => ({
         error: REFUSED_AT_ONCE,
      }));
      // Not every table four times over: the database had no session for
      // the first, so none for the rest.
      expect(reads).toEqual([["t0"], ["t0"], ["t0"], ["t0"]]);
      expect(job.refusal).toBeInstanceOf(DatabaseBusyError);
      expect(reply.errors).toEqual({
         t0: REFUSED_AT_ONCE,
         t1: REFUSED_AT_ONCE,
         t2: REFUSED_AT_ONCE,
         t3: REFUSED_AT_ONCE,
      });
   });

   it("stops reading once its job has ended", async () => {
      const { reply, reads } = await ask((table, jobs) => {
         jobs.delete("job");
         return { schema: { name: table } };
      });
      expect(reads).toEqual([["t0"]]);
      expect(Object.keys(reply.schemas ?? {})).toEqual(["t0"]);
      expect(Object.keys(reply.errors ?? {}).sort()).toEqual([
         "t1",
         "t2",
         "t3",
      ]);
   });
});
