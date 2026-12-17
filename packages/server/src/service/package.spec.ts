// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { ModelPolicy } from "./model_policy";
import { runInternalSQL } from "./duckdb_lockdown";
import { unrecordedAudit } from "./access_record";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import "@malloydata/db-duckdb/native";
import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { Stats } from "fs";
import fs from "fs/promises";
import { join, resolve } from "path";
import { pathToFileURL } from "url";
import sinon from "sinon";
import { PackageNotFoundError } from "../errors";
import { installSettings } from "../test_helpers/settings_env";
import { Model } from "./model";
import { Package } from "./package";

// Minimal partial types for mocking
type PartialModel = Pick<Model, "getPath">;

describe("service/package", () => {
   const testPackageDirectory = resolve("testPackage");

   beforeEach(async () => {
      await fs.mkdir(testPackageDirectory, { recursive: true });
      await fs.writeFile(join(testPackageDirectory, "model1.model"), "");
      // Create a simple parquet file with schema "name: string, value: int"
      const parquetBuffer = Buffer.from("Name,Value\nJohn,10\nJane,20\nJim,30");

      await fs.writeFile(
         join(testPackageDirectory, "database.csv"),
         parquetBuffer,
      );
      const publisherContent = JSON.stringify({ description: "Test package" });
      await fs.writeFile(
         join(testPackageDirectory, "publisher.json"),
         publisherContent,
      );
   });

   afterEach(async () => {
      sinon.restore();
      // On Windows, DuckDB connections may still have file handles open,
      // causing EBUSY errors. Retry deletion with exponential backoff.
      const maxRetries = 3;
      const delay = 50; // Start with 50ms
      let lastError: unknown;

      for (let attempt = 0; attempt < maxRetries; attempt++) {
         try {
            await fs.rm(testPackageDirectory, { recursive: true, force: true });
            return; // Success, exit retry loop
         } catch (error) {
            lastError = error;
            const errnoError = error as NodeJS.ErrnoException;
            // Only retry on EBUSY errors (Windows file handle still open)
            if (errnoError.code !== "EBUSY") {
               throw error; // Non-EBUSY errors should be thrown immediately
            }
            // Exponential backoff: 50ms, 100ms, 200ms, 400ms, 800ms
            if (attempt < maxRetries - 1) {
               await new Promise((resolve) => setTimeout(resolve, delay));
            }
         }
      }
      // If we've exhausted retries, ignore EBUSY errors as they don't affect test results
      // and the files will be cleaned up eventually
      if ((lastError as NodeJS.ErrnoException).code !== "EBUSY") {
         throw lastError;
      }
   });

   it("should create a package instance", async () => {
      // Using 'as any' for simplified mock Map value in test
      const pkg = new Package(
         "testProject",
         "testPackage",
         testPackageDirectory,
         { name: "testPackage", description: "Test package" },
         [],
         new Map([
            [
               "model1.malloy",
               {
                  getPath: () => "model1.malloy",
                  getGivens: () => [],
                  getCompilationError: () => undefined,
               } as unknown as Model,
            ],
            [
               "model2.malloynb",
               {
                  getPath: () => "model2.malloynb",
                  getGivens: () => [],
                  getCompilationError: () => undefined,
               } as unknown as Model,
            ],
         ]),
      );

      expect(pkg).toBeInstanceOf(Package);
   });

   describe("a data file's row count beside a gated source (K-1)", () => {
      const listed = async (model: string) => {
         await fs.writeFile(join(testPackageDirectory, "m.malloy"), model);
         const pkg = await Package.create(
            "testProject",
            "testPackage",
            testPackageDirectory,
            new Map(),
         );
         try {
            return pkg.listDatabases().find((d) => d.path === "database.csv")
               ?.info;
         } finally {
            await pkg.releaseConnections();
            await fs.rm(join(testPackageDirectory, "m.malloy"));
         }
      };

      it(
         "is withheld when any source carries a gate, which the count is read past",
         async () => {
            const info = await listed(
               [
                  "##! experimental { givens }",
                  "given: NAMES :: string[]",
                  "#(access_filter) Name in $NAMES",
                  "source: s is duckdb.table('database.csv')",
               ].join("\n"),
            );
            expect(info?.columns?.map((c) => c.name)).toEqual([
               "Name",
               "Value",
            ]);
            expect(info).not.toHaveProperty("rowCount");
         },
         { timeout: 30000 },
      );

      it("is withheld beside a model that did not compile, whose gates cannot be read", () => {
         const counted = {
            path: "database.csv",
            type: "embedded" as const,
            info: { name: "database.csv", columns: [], rowCount: 3 },
         };
         const placeholder = Model.fromCompilationError(
            "testPackage",
            "m.malloy",
            "model",
            new Error("does not compile"),
            { policy: ModelPolicy.standalone() },
         );
         const pkg = new Package(
            "testProject",
            "testPackage",
            testPackageDirectory,
            { name: "testPackage" },
            [counted],
            new Map([["m.malloy", placeholder]]),
         );
         expect(pkg.listDatabases()[0].info).not.toHaveProperty("rowCount");
         // The control: a package of no model lists its count.
         const empty = new Package(
            "testProject",
            "testPackage",
            testPackageDirectory,
            { name: "testPackage" },
            [counted],
            new Map(),
         );
         expect(empty.listDatabases()[0].info?.rowCount).toBe(3);
      });

      it(
         "is listed when no source carries one",
         async () => {
            const info = await listed(
               "source: s is duckdb.table('database.csv')",
            );
            expect(info?.rowCount).toBe(3);
         },
         { timeout: 30000 },
      );
   });

   describe("per-package sandbox extension pinning", () => {
      let restoreSettings: (() => void) | undefined;
      afterEach(() => {
         restoreSettings?.();
         restoreSettings = undefined;
      });

      it(
         "pins autoinstall off on the :memory: sandbox under local-only",
         async () => {
            // Regression guard for the sandbox bypass: the per-package sandbox
            // has no attached databases, so the environment attach paths never
            // touch it. Under local-only it must still never auto-install an
            // extension, or a sandbox query referencing an unbaked extension
            // could silently fetch from the CDN. Its sandboxed policy turns
            // auto-install off as an option (duckdb_lockdown.ts).
            restoreSettings = installSettings({
               env: { EXTENSION_FETCH_POLICY: "local-only" },
            }).restore;
            const pkg = await Package.create(
               "testProject",
               "testPackage",
               testPackageDirectory,
               new Map(),
            );
            try {
               const sandbox = (await pkg
                  .getMalloyConfig()
                  .connections.lookupConnection("duckdb")) as DuckDBConnection;
               const result = await runInternalSQL(
                  sandbox,
                  "SELECT current_setting('autoinstall_known_extensions') AS v",
               );
               expect(result.rows).toEqual([{ v: false }]);
            } finally {
               await pkg.releaseConnections();
            }
         },
         { timeout: 30000 },
      );
   });

   describe("importedModelPaths", () => {
      const urlOf = (rel: string) =>
         pathToFileURL(join(testPackageDirectory, rel)).toString();
      const modelImporting = (imports: string[]) =>
         ({
            getModelDef: () => ({
               imports: imports.map((importURL) => ({ importURL })),
            }),
         }) as unknown as Model;

      it("names a model's direct imports by their paths under the package, once each, in order", () => {
         const pkg = new Package(
            "testProject",
            "testPackage",
            testPackageDirectory,
            { name: "testPackage" },
            [],
            new Map([
               [
                  "index.malloy",
                  modelImporting([
                     urlOf("lib/airports.malloy"),
                     urlOf("broken.malloy"),
                     urlOf("lib/airports.malloy"),
                  ]),
               ],
               ["lib/airports.malloy", modelImporting([])],
            ]),
         );
         // broken.malloy is not among the package's models (it did not
         // compile), and is still named by its path under the package.
         expect(pkg.importedModelPaths("index.malloy")).toEqual([
            "lib/airports.malloy",
            "broken.malloy",
         ]);
         expect(pkg.importedModelPaths("lib/airports.malloy")).toEqual([]);
         expect(pkg.importedModelPaths("missing.malloy")).toEqual([]);
      });

      it("never names a file outside the package, or a URL that is not a file", () => {
         const pkg = new Package(
            "testProject",
            "testPackage",
            testPackageDirectory,
            { name: "testPackage" },
            [],
            new Map([
               [
                  "index.malloy",
                  modelImporting([
                     pathToFileURL(
                        join(testPackageDirectory, "..", "x.malloy"),
                     ).toString(),
                     "https://example.com/y.malloy",
                  ]),
               ],
            ]),
         );
         expect(pkg.importedModelPaths("index.malloy")).toEqual([]);
      });
   });

   describe("instance methods", () => {
      describe("create", () => {
         it("should throw PackageNotFoundError, which a router re-places on, if the package's own folder is gone", async () => {
            const error = await Package.create(
               "testProject",
               "testPackage",
               join(testPackageDirectory, "no-such-folder"),
               new Map(),
            ).catch((e: unknown) => e as Error);
            expect(error).toBeInstanceOf(PackageNotFoundError);
            expect((error as Error).message).toMatch(/directory .* is gone/);
         });
         it("should throw PackageNotFoundError if the package manifest does not exist", async () => {
            await fs.rm(join(testPackageDirectory, "publisher.json"));
            sinon.stub(fs, "stat").rejects(new Error("File not found"));

            await expect(
               Package.create(
                  "testProject",
                  "testPackage",
                  testPackageDirectory,
                  new Map(),
               ),
            ).rejects.toBeInstanceOf(PackageNotFoundError);
         });
         it(
            "should return a Package object if the package exists",
            async () => {
               sinon.stub(fs, "stat").resolves();
               const readFileStub = sinon
                  .stub(fs, "readFile")
                  .resolves(
                     Buffer.from(
                        JSON.stringify({ description: "Test package" }),
                     ),
                  );

               // Still use Partial<Model> for the stub resolution type
               sinon
                  .stub(Model, "create")
                  // @ts-expect-error PartialModel is a partial type
                  .resolves({ getPath: () => "model1.model" } as PartialModel);

               readFileStub.restore();
               readFileStub.resolves(Buffer.from(JSON.stringify([])));

               const packageInstance = await Package.create(
                  "testProject",
                  "testPackage",
                  testPackageDirectory,
                  new Map(),
               );

               expect(packageInstance).toBeInstanceOf(Package);
               expect(packageInstance.getPackageName()).toBe("testPackage");
               expect(packageInstance.getPackageMetadata().description).toBe(
                  "Test package",
               );
               expect(packageInstance.listDatabases()).toEqual([
                  {
                     path: "database.csv",
                     type: "embedded",
                     info: {
                        name: "database.csv",
                        columns: [
                           { name: "Name", type: "string" },
                           { name: "Value", type: "number" },
                        ],
                        rowCount: 3,
                     },
                  },
               ]);
               expect(packageInstance.listModels()).toBeEmpty();
            },
            { timeout: 20000 },
         );

         it(
            "uses package-root-relative DuckDB file paths for nested models",
            async () => {
               await fs.mkdir(join(testPackageDirectory, "data"), {
                  recursive: true,
               });
               await fs.mkdir(join(testPackageDirectory, "models"), {
                  recursive: true,
               });
               await fs.writeFile(
                  join(testPackageDirectory, "data", "root.csv"),
                  "name,value\nalpha,1\nbeta,2\n",
               );
               await fs.writeFile(
                  join(testPackageDirectory, "models", "root_read.malloy"),
                  [
                     "source: rows is duckdb.table('data/root.csv')",
                     "query: row_count is rows -> { aggregate: c is count() }",
                  ].join("\n"),
               );

               const absolutePackageDirectory = resolve(testPackageDirectory);
               const packageInstance = await Package.create(
                  "testProject",
                  "testPackage",
                  absolutePackageDirectory,
                  new Map(),
               );
               try {
                  const rootModel = packageInstance.getModel(
                     "models/root_read.malloy",
                  );
                  expect(rootModel).toBeDefined();
                  const rootResults = await rootModel!.runQuery(
                     unrecordedAudit(),
                     { queryName: "row_count" },
                  );
                  expect(
                     (rootResults.compactResult as { c: number }[])[0]?.c,
                  ).toBe(2);
               } finally {
                  await packageInstance.releaseConnections();
               }
            },
            { timeout: 20000 },
         );

         it(
            "does not resolve DuckDB file paths relative to the model directory",
            async () => {
               await fs.mkdir(join(testPackageDirectory, "models"), {
                  recursive: true,
               });
               await fs.writeFile(
                  join(testPackageDirectory, "models", "sibling.csv"),
                  "name,value\nnested,3\n",
               );
               await fs.writeFile(
                  join(testPackageDirectory, "models", "sibling_read.malloy"),
                  [
                     "source: rows is duckdb.table('./sibling.csv')",
                     "query: row_count is rows -> { aggregate: c is count() }",
                  ].join("\n"),
               );

               await expect(
                  Package.create(
                     "testProject",
                     "testPackage",
                     resolve(testPackageDirectory),
                     new Map(),
                  ),
               ).rejects.toThrow();
            },
            { timeout: 20000 },
         );

         it(
            "confines the sandbox to the package root",
            async () => {
               const outsidePath = resolve(
                  testPackageDirectory,
                  "..",
                  "outside-package.csv",
               );
               await fs.mkdir(join(testPackageDirectory, "models"), {
                  recursive: true,
               });
               await fs.writeFile(outsidePath, "name,value\noutside,9\n");
               await fs.writeFile(
                  join(testPackageDirectory, "models", "outside_read.malloy"),
                  [
                     "source: rows is duckdb.table('../outside-package.csv')",
                     "query: row_count is rows -> { aggregate: c is count() }",
                  ].join("\n"),
               );

               try {
                  // A read outside the package is refused by the sandbox's
                  // DuckDB lockdown (duckdb_lockdown.ts), so the model fails
                  // to compile and the package to load.
                  await expect(
                     Package.create(
                        "testProject",
                        "testPackage",
                        resolve(testPackageDirectory),
                        new Map(),
                     ),
                  ).rejects.toThrow(/Permission Error/);
               } finally {
                  await fs.rm(outsidePath, { force: true });
               }
            },
            { timeout: 20000 },
         );
      });

      describe("listModels", () => {
         it("should return a list of models with their paths and types", async () => {
            // Using 'as any' for simplified mock Map value in test
            const packageInstance = new Package(
               "testProject",
               "testPackage",
               testPackageDirectory,
               { name: "testPackage", description: "Test package" },
               [],
               new Map([
                  [
                     "model1.malloy",
                     {
                        getPath: () => "model1.malloy",
                        getType: () => "model",
                        getModel: () => "foo",
                        getGivens: () => [],
                        getCompilationError: () => undefined,
                     } as unknown as Model,
                  ],
                  [
                     "model2.malloynb",
                     {
                        getPath: () => "model2.malloynb",
                        getNotebookError: () => {
                           return {
                              message: "This is the error",
                           };
                        },
                        // A notebook that failed to compile has no annotations
                        // and no cells, so it resolves no title or description
                        // and lists as its path.
                        getNotebookListing: () => ({}),
                        getGivens: () => [],
                        getCompilationError: () => undefined,
                     } as unknown as Model,
                  ],
               ]),
            );

            const models = await packageInstance.listModels();
            expect(models).toEqual([
               {
                  // @ts-expect-error TODO: Fix missing projectName type in API
                  environmentName: "testProject",
                  packageName: "testPackage",
                  path: "model1.malloy",
                  // No surface in this package, so it hides no model.
                  isHidden: false,
                  error: undefined,
               },
            ]);
         });
      });

      describe("getDatabaseInfo", () => {
         it("should return the size of the database file", async () => {
            sinon.stub(fs, "stat").resolves({ size: 13 } as Stats);

            // `getDatabaseInfo` now requires the caller to pass in the
            // shared DuckDB connection (resolved once by `readDatabases`
            // off the package's MalloyConfig). For this isolated unit
            // test we mint a fresh ephemeral one — production paths
            // reuse a single connection per package via `Package.create`.
            const conn = new DuckDBConnection("duckdb");

            // @ts-expect-error Accessing private static method for testing
            const info = await Package.getDatabaseInfo(
               testPackageDirectory,
               "database.csv",
               conn,
            );

            expect(info).toEqual({
               name: "database.csv",
               columns: [
                  { name: "Name", type: "string" },
                  { name: "Value", type: "number" },
               ],
               rowCount: 3,
            });
         });

         it("should probe a data file whose name is outside the bare-path set", async () => {
            // DuckDB's table-path check takes a bare path only when every
            // character is in a short safe set, so these files used to list
            // with `error` and no `info`. A double quote can't appear in a
            // Windows file name.
            const names = [
               "Revenue by month.csv",
               "Bob's sales.csv",
               "orders (1).csv",
               "données.csv",
               ...(process.platform === "win32" ? [] : ['say "hi".csv']),
            ];
            await fs.mkdir(join(testPackageDirectory, "data"), {
               recursive: true,
            });
            const csv = "Name,Value\nJohn,10\nJane,20\nJim,30";
            const conn = new DuckDBConnection("duckdb");

            for (const file of names) {
               await fs.writeFile(
                  join(testPackageDirectory, "data", file),
                  csv,
               );
               const name = `data/${file}`;
               // @ts-expect-error Accessing private static method for testing
               const info = await Package.getDatabaseInfo(
                  testPackageDirectory,
                  name,
                  conn,
               );
               expect(info).toEqual({
                  name,
                  columns: [
                     { name: "Name", type: "string" },
                     { name: "Value", type: "number" },
                  ],
                  rowCount: 3,
               });
            }
         });

         it("refuses a data file whose path holds `;`, `--` or a glob character", async () => {
            // Malloy refuses `;` and `--` anywhere in a table path, even
            // quoted, and DuckDB reads `[`, `?` and `*` as a glob. Each file
            // lists with `error` and no `info`. `a-b.csv` is the control: it
            // must read, so a checkout path that itself holds `--` can't make
            // the refusals pass for the wrong reason.
            await fs.mkdir(join(testPackageDirectory, "data"), {
               recursive: true,
            });
            const conn = new DuckDBConnection("duckdb");
            const probe = async (file: string, csv: string) => {
               await fs.writeFile(
                  join(testPackageDirectory, "data", file),
                  csv,
               );
               // @ts-expect-error Accessing private static method for testing
               return Package.getDatabaseInfo(
                  testPackageDirectory,
                  `data/${file}`,
                  conn,
               );
            };
            expect(
               (await probe("a-b.csv", "Name,Value\nJohn,10")).rowCount,
            ).toBe(1);
            for (const file of ["a;b.csv", "a--b.csv"]) {
               await expect(probe(file, "Name,Value\nJohn,10")).rejects.toThrow(
                  "forbidden character `;` or `--`",
               );
            }
            // The refusal throws before DuckDB reads anything, so the message
            // is the proof. `?` and `*` can't appear in a Windows file name.
            const globNames = [
               "[x].csv",
               ...(process.platform === "win32" ? [] : ["x?.csv", "x*.csv"]),
            ];
            for (const file of globNames) {
               await expect(probe(file, "Name,Value\nJohn,10")).rejects.toThrow(
                  "pattern matching other files",
               );
            }
         });

         it("should probe an xlsx database file", async () => {
            // Real committed fixture: DuckDB's excel extension reads it via the
            // same duckdb.table() replacement scan the csv path uses.
            await fs.copyFile(
               join("tests", "fixtures", "xlsx", "database.xlsx"),
               join(testPackageDirectory, "database.xlsx"),
            );
            const conn = new DuckDBConnection("duckdb");

            // Unlike parquet/csv (statically linked), excel is downloaded from
            // extensions.duckdb.org on demand. Some CI runners (notably the
            // hosted macOS fleet, per bake-duckdb-extensions.js) cannot reach
            // that CDN, so skip the read there rather than fail; the Linux e2e
            // and the extension-independent specs still cover this path.
            try {
               await conn.runSQL("INSTALL excel; LOAD excel;");
            } catch {
               console.warn(
                  "Skipping xlsx probe test: excel extension could not be installed (offline runner)",
               );
               await conn.close();
               return;
            }

            // @ts-expect-error Accessing private static method for testing
            const info = await Package.getDatabaseInfo(
               testPackageDirectory,
               "database.xlsx",
               conn,
            );

            expect(info).toEqual({
               name: "database.xlsx",
               columns: [
                  { name: "Name", type: "string" },
                  // xlsx stores every number as a double, so numeric columns
                  // always surface as Malloy `number`.
                  { name: "Value", type: "number" },
               ],
               rowCount: 3,
            });
         });
      });

      describe("getDatabasePaths", () => {
         it("should list xlsx files alongside parquet and csv", async () => {
            await fs.copyFile(
               join("tests", "fixtures", "xlsx", "database.xlsx"),
               join(testPackageDirectory, "database.xlsx"),
            );

            // @ts-expect-error Accessing private static method for testing
            const paths = await Package.getDatabasePaths(testPackageDirectory);

            expect(paths.sort()).toEqual(["database.csv", "database.xlsx"]);
         });

         it("should skip Excel owner files (~$name.xlsx)", async () => {
            // Excel creates this sibling while a workbook is open; it is not a
            // valid zip, so probing it would throw and drop the package.
            await fs.writeFile(
               join(testPackageDirectory, "~$database.xlsx"),
               "not a real xlsx",
            );

            // @ts-expect-error Accessing private static method for testing
            const paths = await Package.getDatabasePaths(testPackageDirectory);

            expect(paths).toEqual(["database.csv"]);
         });
      });

      describe("readDatabases", () => {
         it("should report an unreadable database file instead of failing the package", async () => {
            // A corrupt or partial spreadsheet must not take the whole package
            // down, but it must not vanish silently either: it stays in the
            // listing carrying `error` instead of `info`, the same way a model
            // that fails to compile is reported. Extension-independent:
            // broken.xlsx throws whether excel loads or not, so this holds on
            // runners without the CDN too.
            await fs.writeFile(
               join(testPackageDirectory, "broken.xlsx"),
               "not a real xlsx",
            );
            const conn = new DuckDBConnection("duckdb");
            const malloyConfig = {
               connections: { lookupConnection: async () => conn },
            } as unknown as MalloyConfig;

            const databases =
               // @ts-expect-error Accessing private static method for testing
               (await Package.readDatabases(
                  testPackageDirectory,
                  malloyConfig,
               )) as {
                  path: string;
                  info?: unknown;
                  error?: string;
               }[];

            // The valid file still loads with a full probe.
            const good = databases.find((d) => d.path === "database.csv");
            expect(good?.info).toBeDefined();
            expect(good?.error).toBeUndefined();

            // The broken one is visible over the API, with a reason.
            const bad = databases.find((d) => d.path === "broken.xlsx");
            expect(bad).toBeDefined();
            expect(bad?.info).toBeUndefined();
            expect(bad?.error).toBeTruthy();
         });
      });
   });

   // A host is authoritative about WHICH TABLE backs a source, never about
   // WHETHER the source may be served frozen: a positive eligibility check on
   // `bindDatabaseServeManifest`, keyed by
   // sourceEntityId (what a database binding actually carries; see
   // `DatabaseSourceEligibility`'s doc in build_plan.ts).
   describe("bindDatabaseServeManifest eligibility gate", () => {
      const packageWith = (
         eligibility:
            | {
                 eligibleEntityIds: Set<string>;
                 refused: Record<string, string>;
              }
            | undefined,
      ) => {
         const pkg = new Package(
            "testProject",
            "testPackage",
            testPackageDirectory,
            { name: "testPackage" },
            [],
            new Map(),
         );
         // Private by design: its only writer is the load path, which needs a
         // compiled package. Set directly to isolate the filter.
         (
            pkg as unknown as {
               databaseSourceEligibility: typeof eligibility;
            }
         ).databaseSourceEligibility = eligibility;
         // Each examined source's dialect, as a real plan carries it: an
         // entry with none is never bound as given.
         (pkg as unknown as { buildPlan: unknown }).buildPlan = {
            graphs: [],
            sources: Object.fromEntries(
               ["eid-eligible", "eid-refused", "eid-known"].map((id) => [
                  `${id}@m.malloy`,
                  {
                     sourceEntityId: id,
                     dialect: "duckdb",
                     connectionName: "duckdb",
                  },
               ]),
            ),
         };
         return pkg;
      };

      it("drops a refused source's entry and keeps its eligible neighbour", async () => {
         const pkg = packageWith({
            eligibleEntityIds: new Set(["eid-eligible"]),
            refused: { "eid-refused": "row_level but not attributed" },
         });

         await pkg.materialization().bindCompiled({
            database: {
               "eid-eligible": { tableName: "t_eligible" },
               "eid-refused": { tableName: "t_refused" },
            },
         });

         expect(
            pkg.materialization().binding.getBuildManifestEntries(),
         ).toEqual({
            "eid-eligible": { tableName: '"t_eligible"' },
         });
      });

      it("refuses every entry when the build plan could not be computed", async () => {
         const pkg = packageWith(undefined);

         await pkg.materialization().bindCompiled({
            database: {
               "eid-eligible": { tableName: "t_eligible" },
            },
         });

         expect(
            pkg.materialization().binding.getBuildManifestEntries(),
         ).toBeUndefined();
      });

      it("refuses an entry naming a source never examined (absence is not eligibility)", async () => {
         const pkg = packageWith({
            eligibleEntityIds: new Set(["eid-known"]),
            refused: {},
         });

         await pkg.materialization().bindCompiled({
            database: {
               "eid-known": { tableName: "t_known" },
               "eid-unknown": { tableName: "t_unknown" },
            },
         });

         expect(
            pkg.materialization().binding.getBuildManifestEntries(),
         ).toEqual({
            "eid-known": { tableName: '"t_known"' },
         });
      });
   });

   // The deprecated inline field, on the package's metadata only while
   // PUBLISHER_PACKAGE_INLINE_FIELDS is on.
   describe("secureGivens", () => {
      let restoreInline: () => void = () => {};
      beforeEach(() => {
         restoreInline = installSettings({
            env: { PUBLISHER_PACKAGE_INLINE_FIELDS: "on" },
         }).restore;
      });
      afterEach(() => restoreInline());

      const stubModel = (
         modelPath: string,
         givens: { name: string; type: string; secure?: boolean }[],
         compilationError?: Error,
      ) =>
         ({
            getPath: () => modelPath,
            getGivens: () => givens,
            getCompilationError: () => compilationError,
            isNotebook: () => modelPath.endsWith(".malloynb"),
            getNotebookListing: () => ({}),
            hasEmptyDiscoverySurface: () => false,
            getDeclaredQueryMetadata: () => [],
            getDeclaredSourceQueryMetadata: () => [],
            declaredFilterSourceNames: () => [],
            declaredFilterNoteFindings: () => [],
            declaredDeprecatedPersistAnnotations: () => [],
            persistedViewBuilds: () => [],
            servedCopyProblems: () => [],
            gateLoadWarnings: () => [],
            physicalTableReads: () => [],
            storedColumnTypeMismatches: () => [],
            getModelDef: () => undefined,
         }) as unknown as Model;
      const roles = { name: "ROLES", type: "string[]", secure: true };
      const pkgWith = (models: Map<string, Model>) =>
         new Package(
            "testProject",
            "testPackage",
            testPackageDirectory,
            { name: "testPackage" },
            [],
            models,
         );
      /** Stands in for any path that installs a new models map (reload, rebuild). */
      const replaceModels = (pkg: Package, models: Map<string, Model>) => {
         (pkg as unknown as { models: Map<string, Model> }).models = models;
      };

      it("is returned by reference, frozen, until the models are replaced", () => {
         const pkg = pkgWith(
            new Map([["a.malloy", stubModel("a.malloy", [roles])]]),
         );
         const first = pkg.getPackageMetadata().secureGivens;
         expect(first).toEqual([
            { name: "ROLES", type: "string[]", modelPaths: ["a.malloy"] },
         ]);
         expect(Object.isFrozen(first)).toBe(true);
         expect(pkg.getPackageMetadata().secureGivens).toBe(first!);

         replaceModels(pkg, new Map([["a.malloy", stubModel("a.malloy", [])]]));
         expect(pkg.getPackageMetadata().secureGivens).toEqual([]);
      });

      it("is absent when any model or notebook failed to compile", () => {
         const pkg = pkgWith(
            new Map([
               ["a.malloy", stubModel("a.malloy", [roles])],
               [
                  "nb.malloynb",
                  stubModel("nb.malloynb", [], new Error("does not compile")),
               ],
            ]),
         );
         const metadata = pkg.getPackageMetadata();
         expect("secureGivens" in metadata).toBe(false);
      });

      it("is never stored from a setPackageMetadata round trip", () => {
         const pkg = pkgWith(
            new Map([["a.malloy", stubModel("a.malloy", [roles])]]),
         );
         pkg.setPackageMetadata({
            ...pkg.getPackageMetadata(),
            description: "edited",
         });
         replaceModels(pkg, new Map([["b.malloy", stubModel("b.malloy", [])]]));
         expect(pkg.getPackageMetadata().secureGivens).toEqual([]);

         // A stale or forged value is dropped even when the models are unknown.
         replaceModels(
            pkg,
            new Map([
               ["b.malloy", stubModel("b.malloy", [], new Error("broken"))],
            ]),
         );
         pkg.setPackageMetadata({
            name: "testPackage",
            secureGivens: [{ name: "X", type: "string", modelPaths: [] }],
         });
         expect("secureGivens" in pkg.getPackageMetadata()).toBe(false);
      });
   });

   describe("getDeclaredQueryMetadata", () => {
      const pkgWith = (metadata: Record<string, unknown>) =>
         new Package(
            "testProject",
            "testPackage",
            testPackageDirectory,
            { name: "testPackage", ...metadata } as never,
            [],
            new Map(),
         );

      it("reads the canonical top-level field", () => {
         expect(
            pkgWith({
               queryMetadata: { team: "finance" },
            }).getDeclaredQueryMetadata(),
         ).toEqual({ team: "finance" });
      });

      it("falls back to the deprecated materialization block", () => {
         // An un-migrated client PATCHes the block and nothing else, so dropping
         // the fallback would silently stop tagging that package's queries.
         expect(
            pkgWith({
               materialization: { queryMetadata: { team: "finance" } },
            }).getDeclaredQueryMetadata(),
         ).toEqual({ team: "finance" });
      });

      it("prefers the canonical field when both are present", () => {
         // Both homes are populated on the way out, so a client that sets only
         // the new one must not have a stale block win over it.
         expect(
            pkgWith({
               queryMetadata: { team: "finance" },
               materialization: { queryMetadata: { team: "stale" } },
            }).getDeclaredQueryMetadata(),
         ).toEqual({ team: "finance" });
      });

      it("is null when neither home carries a bag", () => {
         expect(pkgWith({}).getDeclaredQueryMetadata()).toBeNull();
         expect(
            pkgWith({
               materialization: { schedule: null },
            }).getDeclaredQueryMetadata(),
         ).toBeNull();
      });
   });
});
