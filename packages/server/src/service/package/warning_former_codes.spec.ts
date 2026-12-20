// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * 0.29.0 renamed the annotation codes to `<route>-<problem>`. Until 0.30.0
 * (deprecation register `annotation-codes-renamed`), a package warning's and
 * a compile problem's `codes` carry its `code` followed by every 0.28 code it
 * replaces, as a load failure's `loadErrors[].codes` does, so a client that
 * matched an old code on a warning still matches. `code` is the new code
 * alone.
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
   RENAMED_ANNOTATION_CODES,
   formerCodes,
   withFindingCodes,
} from "../core/annotations/former_codes";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "./load/package_load_pool";
import { Package } from "./package";
import { writeTempPackage } from "../../test_helpers/temp_package";

const ROWS = `duckdb.sql("select * from (values (1,'east'),(2,'west')) as t(id, region)")`;

describe("a warning's codes", () => {
   it("carry each renamed code's 0.28 codes after it", () => {
      for (const [code, former] of Object.entries(RENAMED_ANNOTATION_CODES)) {
         const warning = withFindingCodes({ code, message: "m" });
         expect(warning.code).toBe(code);
         expect(warning.codes).toEqual([code, ...formerCodes(code)]);
         for (const old of former) expect(warning.codes).toContain(old);
      }
   });

   it("still match deprecated-filter, extract-invalid and storage-retired", () => {
      const codesOf = (code: string) =>
         withFindingCodes({ code, message: "m", severity: "warn" }).codes ?? [];
      expect(codesOf("filter-deprecated")).toEqual([
         "filter-deprecated",
         "deprecated-filter",
      ]);
      for (const code of ["extract-bad-value", "extract-misplaced"])
         expect(codesOf(code)).toContain("extract-invalid");
      for (const code of [
         "materialize-retired-key",
         "persist-retired-key",
         "rollup-retired-key",
      ])
         expect(codesOf(code)).toContain("storage-retired");
   });

   it("are the code alone when it was not renamed, and absent with no code", () => {
      expect(
         withFindingCodes({ code: "render-tag", message: "m" }).codes,
      ).toEqual(["render-tag"]);
      expect(withFindingCodes({ message: "m" })).not.toHaveProperty("codes");
   });
});

describe("a loaded package's warnings", () => {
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
            prefix: "publisher-former-codes-",
            manifest: { name: "pkg", description: "former codes" },
         },
      ).dir;
      duckdb = new DuckDBConnection("duckdb", ":memory:");
   });

   afterEach(async () => {
      await duckdb.close();
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   it("carry deprecated-filter in codes on a #(filter) warning", async () => {
      fs.writeFileSync(
         path.join(tempDir, "model.malloy"),
         `#(filter) dimension=region type=in\nsource: filtered is ${ROWS} extend { measure: n is count() }\n`,
      );
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
      const pkg = await Package.create("env", "pkg", tempDir, config);
      const warning = (pkg.getPackageMetadata().warnings ?? []).find(
         (w) => w.code === "filter-deprecated",
      );
      expect(warning?.codes).toEqual([
         "filter-deprecated",
         "deprecated-filter",
      ]);
      // Every coded warning carries codes, its code first.
      for (const w of pkg.getPackageMetadata().warnings ?? [])
         if (w.code !== undefined) expect(w.codes?.[0]).toBe(w.code);
   });
});
