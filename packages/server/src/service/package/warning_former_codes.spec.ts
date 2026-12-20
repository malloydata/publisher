// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * 0.29.0 renamed the annotation codes to `<route>-<problem>`. Through 0.29.x
 * (deprecation register `annotation-codes-renamed`) a renamed finding leaves
 * the server with its 0.28 code as `code` and `codes[0]`, the new code after
 * it in `codes`, and its message's `[code]` the 0.28 code; 0.30.0 swaps them.
 * A finding whose code was not renamed is unchanged.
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
   legacyCodedText,
   wireCodesOfText,
   wireFinding,
} from "../core/annotations/former_codes";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "./load/package_load_pool";
import { Package } from "./package";
import { writeTempPackage } from "../../test_helpers/temp_package";

const ROWS = `duckdb.sql("select * from (values (1,'east'),(2,'west')) as t(id, region)")`;

/** A renamed finding through 0.29.x: the 0.28 code primary, the new one in codes. */
function expectLegacy(
   finding: { code?: string; codes?: string[] },
   legacy: string,
   renamed: string,
) {
   expect(finding.code).toBe(legacy);
   expect(finding.codes?.[0]).toBe(legacy);
   expect(finding.codes).toContain(renamed);
}

describe("a finding's code through 0.29.x", () => {
   it("is a 0.28 code for every renamed code, the new code right after it in codes", () => {
      for (const code of Object.keys(RENAMED_ANNOTATION_CODES)) {
         const finding = wireFinding({ code, message: "m" });
         const legacy = finding.code ?? "";
         expect(formerCodes(code).includes(legacy) || legacy === code).toBe(
            true,
         );
         expect(finding.codes?.[0]).toBe(legacy);
         expect(finding.codes).toContain(code);
         for (const old of formerCodes(code))
            expect(finding.codes).toContain(old);
      }
   });

   it("keeps deprecated-filter, extract-invalid and storage-retired primary", () => {
      expectLegacy(
         wireFinding({ code: "filter-deprecated", message: "m" }),
         "deprecated-filter",
         "filter-deprecated",
      );
      for (const code of [
         "extract-bad-value",
         "extract-misplaced",
         "extract-multi-declaration",
      ]) {
         expectLegacy(
            wireFinding({ code, message: "m" }),
            "extract-invalid",
            code,
         );
      }
      // storage= on a source or a view (retiredStorageFindings), and on a rollup.
      const source =
         'model.malloy line 3: #(materialize) storage="lake" on orders is retired: write `#(extract) into=lake.orders` in its place. [materialize-retired-key]';
      const rollup =
         'model.malloy line 7: a rollup on orders: storage="lake" on a rollup is retired: remove it, and the rollup is built in its base\'s own warehouse. [rollup-retired-key]';
      expectLegacy(
         wireFinding({ code: "materialize-retired-key", message: source }),
         "storage-retired",
         "materialize-retired-key",
      );
      expectLegacy(
         wireFinding({ code: "rollup-retired-key", message: rollup }),
         "storage-retired",
         "rollup-retired-key",
      );
      expect(wireCodesOfText(`${source}\n${rollup}`)).toEqual([
         "storage-retired",
         "materialize-retired-key",
         "rollup-retired-key",
      ]);
      // The message's [code] is the 0.28 code too.
      expect(legacyCodedText(source)).toEndWith(" [storage-retired]");
      expect(
         wireFinding({ code: "materialize-retired-key", message: source })
            .message,
      ).toEndWith(" [storage-retired]");
   });

   it("tells apart the 0.28 codes one new code merged, by the finding", () => {
      // A retired key other than storage= kept its own code on 0.28.
      const partition = wireFinding({
         code: "materialize-retired-key",
         message: "`partition=` is retired, so remove it",
      });
      expect(partition.code).toBe("materialize-retired-key");
      expect(partition.codes).toEqual([
         "materialize-retired-key",
         "storage-retired",
      ]);
      // A misspelled route was the shared near miss; a bare tag, <route>-invalid.
      expect(
         wireFinding({
            code: "classification-near-miss",
            message:
               "`#(clasification) pii` is not read as `#(classification)`, so it does nothing (did you mean `#(classification)`?)",
         }).code,
      ).toBe("annotation-near-miss");
      expect(
         wireFinding({
            code: "doc-near-miss",
            message:
               "`# doc Revenue` is a render tag named for `#(doc)`, which nothing reads, so it does nothing",
         }).code,
      ).toBe("doc-invalid");
      expect(
         wireFinding({ code: "materialize-near-miss", message: "m" }).code,
      ).toBe("materialization-near-miss");
      expect(
         wireFinding({ code: "authorize-near-miss", message: "m" }).code,
      ).toBe("annotation-gate-near-miss");
      expect(
         wireFinding({
            code: "rollup-misplaced",
            message:
               '#(rollup) is on "region" of source "orders", which is not a measure',
         }).code,
      ).toBe("rollup-not-a-measure");
      expect(wireFinding({ code: "rollup-misplaced", message: "m" }).code).toBe(
         "rollup-invalid",
      );
      expect(
         wireFinding({
            code: "index-retired-key",
            message: "`refresh=` on #(index) is retired",
         }).code,
      ).toBe("freshness-key-unknown");
   });

   it("leaves a code that was not renamed alone", () => {
      for (const code of [
         "render-tag",
         "persist-unknown-key",
         "materialize-not-built",
         "authorize-bad-value",
      ]) {
         const finding = wireFinding({ code, message: `x. [${code}]` });
         expect(finding.code).toBe(code);
         expect(finding.codes).toEqual([code]);
         expect(finding.message).toBe(`x. [${code}]`);
      }
      expect(wireFinding({ message: "m" })).not.toHaveProperty("codes");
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

   it("code a #(filter) warning deprecated-filter, with filter-deprecated after it", async () => {
      fs.writeFileSync(
         path.join(tempDir, "model.malloy"),
         `#(filter) dimension=region type=in\nsource: filtered is ${ROWS} extend { measure: n is count() }\n`,
      );
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
      const pkg = await Package.create("env", "pkg", tempDir, config);
      const warnings = pkg.getPackageMetadata().warnings ?? [];
      const warning = warnings.find((w) => w.code === "deprecated-filter");
      expect(warning?.codes).toEqual([
         "deprecated-filter",
         "filter-deprecated",
      ]);
      expect(warnings.some((w) => w.code === "filter-deprecated")).toBe(false);
      // Every coded warning carries codes, its code first.
      for (const w of warnings)
         if (w.code !== undefined) expect(w.codes?.[0]).toBe(w.code);
   });
});
