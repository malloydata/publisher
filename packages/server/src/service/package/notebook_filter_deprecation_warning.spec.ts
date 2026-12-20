// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// DEPRECATED FEATURE COVERAGE — delete together with `.malloynb` notebooks
// and `#(filter)` (see RELEASE_NOTES deprecations). Every test in this file
// is about those deprecated features.

/**
 * A source a `.malloynb` notebook declares with `#(filter)` gets the
 * `filter-deprecated` warning a `.malloy` file's does, once, on
 * the notebook. Advisory: the package still loads.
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
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "./load/package_load_pool";
import { Package } from "./package";
import { writeTempPackage } from "../../test_helpers/temp_package";

const ROWS = `duckdb.sql("select * from (values (1,'east'),(2,'west')) as t(id, region)")`;

describe("a notebook-declared #(filter) source", () => {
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
            prefix: "publisher-nb-filter-",
            manifest: { name: "pkg", description: "notebook filter" },
         },
      ).dir;
      duckdb = new DuckDBConnection("duckdb", ":memory:");
   });

   afterEach(async () => {
      await duckdb.close();
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   it("warns filter-deprecated once, naming the notebook", async () => {
      fs.writeFileSync(
         path.join(tempDir, "legacy.malloynb"),
         `>>>markdown\n# Legacy\n>>>malloy\n#(filter) dimension=region type=in\nsource: nb_filtered is ${ROWS} extend { measure: n is count() }\n>>>malloy\nrun: nb_filtered -> { aggregate: n }`,
      );
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
      const pkg = await Package.create("env", "pkg", tempDir, config);
      // 0.29.x answers 0.28's deprecated-filter, filter-deprecated after it.
      const found = (pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === "deprecated-filter",
      );
      expect(found[0]?.codes).toEqual([
         "deprecated-filter",
         "filter-deprecated",
      ]);
      expect(found).toHaveLength(1);
      expect(found[0]).toMatchObject({
         model: "legacy.malloynb",
         subject: "nb_filtered",
         severity: "warn",
      });
   });
});
