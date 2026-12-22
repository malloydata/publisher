// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `.malloynb` is a file Publisher no longer reads. A package that ships one
 * loads without it: the file is not compiled, not a model and not a report,
 * and the package carries one `malloynb-ignored` warning per such file.
 * Drives `Package.create` on the worker path, as the other warnings specs do.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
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
import * as path from "path";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "./load/package_load_pool";
import * as deprecatedUsage from "../../deprecations/deprecated_usage_metrics";
import { Package } from "./package";
import { writeTempPackage } from "../../test_helpers/temp_package";

const MODEL = `source: rows is duckdb.sql("select 1 as id") extend { measure: n is count() }
`;

describe("a package with a .malloynb", () => {
   let tempDir: string;
   let pool: PackageLoadPool;
   let duckdb: DuckDBConnection;

   beforeAll(async () => {
      pool = new PackageLoadPool(1);
      await __setPackageLoadPoolForTests(pool);
   });

   afterAll(async () => {
      await __setPackageLoadPoolForTests(null);
   });

   beforeEach(() => {
      tempDir = writeTempPackage(
         {},
         {
            prefix: "publisher-malloynb-",
            manifest: { name: "pkg", description: "a legacy notebook" },
         },
      ).dir;
      duckdb = new DuckDBConnection("duckdb", ":memory:");
   });

   afterEach(async () => {
      await duckdb.close();
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   function write(file: string, text: string): void {
      const target = path.join(tempDir, file);
      fs.mkdirSync(path.dirname(target), { recursive: true });
      fs.writeFileSync(target, text);
   }

   async function load(dryRun = false): Promise<Package> {
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
      return Package.create("env", "pkg", tempDir, config, false, { dryRun });
   }

   const ignoredOf = (pkg: Package) =>
      (pkg.getPackageMetadata().warnings ?? [])
         .filter((w) => w.code === "malloynb-ignored")
         .map((w) => w.subject);

   it("loads, ignores the file, warns once per file, and counts each one", async () => {
      write("models/rows.malloy", MODEL);
      write(
         "README.malloynb",
         `>>>markdown\n# Legacy\n>>>malloy\nimport "models/rows.malloy"\n>>>malloy\nrun: rows -> { aggregate: n }`,
      );
      // Not Malloy at all: it would fail to compile if anything still read it.
      write("notebooks/broken.malloynb", ">>>malloy\nrun: nothing_here ->");

      const counted = spyOn(deprecatedUsage, "recordDeprecatedUsage");
      let pkg: Package;
      try {
         pkg = await load();
         expect(counted).toHaveBeenCalledWith("malloynb", 2);
      } finally {
         counted.mockRestore();
      }

      expect(pkg.getModelPaths()).toEqual(["models/rows.malloy"]);
      expect(pkg.getModel("README.malloynb")).toBeUndefined();
      expect(pkg.getModel("notebooks/broken.malloynb")).toBeUndefined();
      expect(pkg.listReports()).toEqual([]);
      expect(await pkg.getReport("README.malloynb")).toBeUndefined();

      const ignored = (pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === "malloynb-ignored",
      );
      expect(ignored).toEqual([
         {
            subject: "README.malloynb",
            code: "malloynb-ignored",
            severity: "warn",
            message: expect.stringContaining(
               "README.malloynb is a .malloynb notebook, a format Publisher no longer reads, so it is ignored: it is not compiled, listed as a report or served.",
            ),
         },
         {
            subject: "notebooks/broken.malloynb",
            code: "malloynb-ignored",
            severity: "warn",
            message: expect.stringContaining(
               "notebooks/broken.malloynb is a .malloynb notebook",
            ),
         },
      ]);
   });

   it("drops the warning on the reload after the file is deleted", async () => {
      write("models/rows.malloy", MODEL);
      write("old.malloynb", ">>>markdown\n# Old\n");
      const pkg = await load();
      expect(ignoredOf(pkg)).toEqual(["old.malloynb"]);

      fs.rmSync(path.join(tempDir, "old.malloynb"));
      expect(await pkg.reloadAllModels({})).toBe(true);

      expect(ignoredOf(pkg)).toEqual([]);
   });

   it("names a file whatever the case of its suffix", async () => {
      write("models/rows.malloy", MODEL);
      write("OLD.MALLOYNB", ">>>markdown\n# Old\n");

      expect(ignoredOf(await load())).toEqual(["OLD.MALLOYNB"]);
   });

   it("does not name a .malloynb a model imports, which the compile reads as that import", async () => {
      write("models/rows.malloy", 'import "../lib.malloynb"\n' + MODEL);
      // No cell markers: plain Malloy, which an import reads as it reads any file.
      write("lib.malloynb", 'source: libs is duckdb.sql("select 7 as n")\n');
      write("old.malloynb", ">>>markdown\n# Old\n");

      const pkg = await load();

      expect(pkg.getModel("models/rows.malloy")?.getCompilationError()).toBe(
         undefined,
      );
      expect(ignoredOf(pkg)).toEqual(["old.malloynb"]);
   });

   it("does not count a dry run's files", async () => {
      write("models/rows.malloy", MODEL);
      write("old.malloynb", ">>>markdown\n# Old\n");
      const counted = spyOn(deprecatedUsage, "recordDeprecatedUsage");
      try {
         const pkg = await load(true);
         expect(ignoredOf(pkg)).toEqual(["old.malloynb"]);
         expect(
            counted.mock.calls.filter(([feature]) => feature === "malloynb"),
         ).toEqual([]);
      } finally {
         counted.mockRestore();
      }
   });

   it("carries no such warning when the package has none", async () => {
      write("models/rows.malloy", MODEL);

      const pkg = await load();

      expect(
         (pkg.getPackageMetadata().warnings ?? []).filter(
            (w) => w.code === "malloynb-ignored",
         ),
      ).toEqual([]);
   });
});
