// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { runInternalSQL } from "./duckdb_lockdown";
import { unrecordedAudit } from "./access_record";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import "@malloydata/db-duckdb/native";
import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { Stats } from "fs";
import fs from "fs/promises";
import { join, resolve } from "path";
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

   describe("instance methods", () => {
      describe("create", () => {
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
   // WHETHER the source may be served frozen — that is decided by compiling the
   // model. These assert the gate that enforces it, because the failure is silent:
   // an admitted binding for a `given`-filtered source serves one caller's rows to
   // everyone, and no error is raised. Scenario
   // `host-binding-honors-row-level-access` proves it end to end: its forged
   // binding names a source absent from `plan.sources`. These keep the gate from
   // being refactored away.
   describe("bindStorageServeBindings eligibility gate", () => {
      /** A structurally complete manifest entry — the shape a host sends. */
      const entry = (sourceName: string, table: string) => ({
         sourceEntityId: `eid-${sourceName}`,
         sourceName,
         physicalTableName: table,
         storageDestinationName: "lake",
         schema: [{ name: "region", type: "VARCHAR" }],
      });

      const packageWith = (
         eligibility:
            | { eligible: string[]; refused: Record<string, string> }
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
         // compiled package. Set directly to isolate the filter. Eligibility is
         // keyed by sourceID, and a binding names the plan sources it
         // materializes, so the plan holds every source the case names.
         const id = (name: string) => `${name}@m.malloy`;
         (
            pkg as unknown as { sourceEligibility: typeof eligibility }
         ).sourceEligibility = eligibility && {
            eligible: eligibility.eligible.map(id),
            refused: Object.fromEntries(
               Object.entries(eligibility.refused).map(([n, r]) => [id(n), r]),
            ),
         };
         const planned = [
            ...(eligibility?.eligible ?? []),
            ...Object.keys(eligibility?.refused ?? {}),
         ];
         (pkg as unknown as { buildPlan: unknown }).buildPlan = {
            graphs: [],
            sources: Object.fromEntries(
               planned.map((name) => [
                  id(name),
                  {
                     name,
                     sourceEntityId: `eid-${name}`,
                     sourceID: id(name),
                     connectionName: "duckdb",
                  },
               ]),
            ),
         };
         return pkg;
      };

      const boundSources = (pkg: Package) =>
         (pkg.getPackageMetadata().storageServeBindings ?? []).map(
            (b) => b.sourceName,
         );

      it("drops a refused source's binding and keeps its eligible neighbour", () => {
         const pkg = packageWith({
            eligible: ["all_rollup"],
            refused: { scoped_rollup: "references a given" },
         });

         pkg.materialization().bind({
            storage: {
               a: entry("all_rollup", "t_all"),
               b: entry("scoped_rollup", "t_all"),
            },
         });

         expect(boundSources(pkg)).toEqual(["all_rollup"]);
      });

      it("keeps a binding only for its eligible source when two models' same-named sources share a table", () => {
         // Two models declare `orders` with identical SQL (one address); one
         // carries a gate the eligibility check refuses. The binding names both
         // plan sources, and only the eligible one may keep it: admitting the
         // binding whole would serve the refused model's source from the table.
         const pkg = new Package(
            "testProject",
            "testPackage",
            testPackageDirectory,
            { name: "testPackage" },
            [],
            new Map(),
         );
         const open = "orders@file:///open.malloy";
         const gated = "orders@file:///gated.malloy";
         (
            pkg as unknown as {
               sourceEligibility: {
                  eligible: string[];
                  refused: Record<string, string>;
               };
            }
         ).sourceEligibility = {
            eligible: [open],
            refused: { [gated]: "protected by a gate" },
         };
         (pkg as unknown as { buildPlan: unknown }).buildPlan = {
            graphs: [],
            sources: {
               [open]: {
                  name: "orders",
                  sourceEntityId: "eid-orders",
                  sourceID: open,
                  connectionName: "duckdb",
               },
               [gated]: {
                  name: "orders",
                  sourceEntityId: "eid-orders",
                  sourceID: gated,
                  connectionName: "duckdb",
               },
            },
         };

         pkg.materialization().bind({
            storage: { a: entry("orders", "t_orders") },
         });

         // The wire projection drops sourceIDs; read the bound set itself.
         const bound = (
            pkg.materialization() as unknown as {
               binding: {
                  storageBindings: {
                     sourceName: string;
                     sourceIDs?: string[];
                  }[];
               };
            }
         ).binding.storageBindings;
         expect(bound.map((b) => b.sourceName)).toEqual(["orders"]);
         expect(bound[0].sourceIDs).toEqual([open]);
      });

      it("refuses every binding when the build plan could not be computed", () => {
         // The plan compute does live schema RPCs, so a warehouse blip during load
         // is the ordinary way this happens — and the package still serves. An
         // unexamined binding must not read as an eligible one.
         const pkg = packageWith(undefined);

         pkg.materialization().bind({
            storage: { a: entry("all_rollup", "t_all") },
         });

         expect(boundSources(pkg)).toEqual([]);
      });

      it("refuses a source the plan never contained", () => {
         // A source with no `#@ persist` annotation produces no plan entry —
         // neither eligible nor refused. Absence is not eligibility.
         const pkg = packageWith({ eligible: ["all_rows"], refused: {} });

         pkg.materialization().bind({
            storage: {
               a: entry("all_rows", "t_all"),
               b: entry("scoped", "t_all"),
            },
         });

         expect(boundSources(pkg)).toEqual(["all_rows"]);
      });

      describe("a published version binds only what its own definition built", () => {
         /** A package whose plan defines each source at the given address. */
         const definedAs = (
            versionId: string | undefined,
            sources: Record<string, string>,
         ) => {
            const pkg = packageWith({
               eligible: Object.keys(sources),
               refused: {},
            });
            pkg.setPackageMetadata({ ...pkg.getPackageMetadata(), versionId });
            (pkg as unknown as { buildPlan: unknown }).buildPlan = {
               graphs: [],
               sources: Object.fromEntries(
                  Object.entries(sources).map(([name, sourceEntityId]) => [
                     `${name}@m.malloy`,
                     {
                        name,
                        sourceEntityId,
                        sourceID: `${name}@m.malloy`,
                        connectionName: "duckdb",
                     },
                  ]),
               ),
            };
            return pkg;
         };
         // What a run stamps: the source's name and its definition's address.
         const built = (sourceName: string, sourceEntityId: string) => ({
            ...entry(sourceName, `t_${sourceName}`),
            sourceEntityId,
         });

         it("serves live a source whose stored table another definition built", () => {
            // Another version rebuilt `orders` from a changed definition, under
            // the name every version of a `scope: package` package shares.
            const pkg = definedAs("1.0.0", {
               orders: "v1-orders",
               items: "items",
            });

            pkg.materialization().bind({
               storage: {
                  a: built("orders", "v2-orders"),
                  b: built("items", "items"),
               },
            });

            expect(boundSources(pkg)).toEqual(["items"]);
         });

         it("binds a table its own definition built", () => {
            const pkg = definedAs("2.0.0", { orders: "v2-orders" });
            pkg.materialization().bind({
               storage: { a: built("orders", "v2-orders") },
            });
            expect(boundSources(pkg)).toEqual(["orders"]);
         });

         it("serves live, in a package with no versions too, a table another definition built", () => {
            // The author edited `orders` in place, and the store (or a host)
            // still holds the table the old definition built under its name.
            const pkg = definedAs(undefined, { orders: "v1-orders" });
            pkg.materialization().bind({
               storage: { a: built("orders", "v2-orders") },
            });
            expect(boundSources(pkg)).toEqual([]);
         });

         it("binds, in a package with no versions, a table its own definition built", () => {
            const pkg = definedAs(undefined, { orders: "v1-orders" });
            pkg.materialization().bind({
               storage: { a: built("orders", "v1-orders") },
            });
            expect(boundSources(pkg)).toEqual(["orders"]);
         });
      });
   });

   // The database-tier analogue of the storage gate above — a positive
   // eligibility check on `bindDatabaseServeManifest`, keyed by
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

      it("drops a refused source's entry and keeps its eligible neighbour", () => {
         const pkg = packageWith({
            eligibleEntityIds: new Set(["eid-eligible"]),
            refused: { "eid-refused": "row_level but not attributed" },
         });

         pkg.materialization().bind({
            database: {
               "eid-eligible": { tableName: "t_eligible" },
               "eid-refused": { tableName: "t_refused" },
            },
         });

         expect(pkg.materialization().getBuildManifestEntries()).toEqual({
            "eid-eligible": { tableName: '"t_eligible"' },
         });
      });

      it("refuses every entry when the build plan could not be computed", () => {
         const pkg = packageWith(undefined);

         pkg.materialization().bind({
            database: {
               "eid-eligible": { tableName: "t_eligible" },
            },
         });

         expect(
            pkg.materialization().getBuildManifestEntries(),
         ).toBeUndefined();
      });

      it("refuses an entry naming a source never examined (absence is not eligibility)", () => {
         const pkg = packageWith({
            eligibleEntityIds: new Set(["eid-known"]),
            refused: {},
         });

         pkg.materialization().bind({
            database: {
               "eid-known": { tableName: "t_known" },
               "eid-unknown": { tableName: "t_unknown" },
            },
         });

         expect(pkg.materialization().getBuildManifestEntries()).toEqual({
            "eid-known": { tableName: '"t_known"' },
         });
      });
   });

   describe("secureGivens", () => {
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
