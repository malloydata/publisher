// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// DEPRECATED FEATURE COVERAGE — delete together with `#(filter)` (see
// RELEASE_NOTES deprecations). Every test in this file is about that
// deprecated feature.

/**
 * A `#(filter)` note the query path cannot apply as written is reported in
 * `getPackageMetadata().warnings`, coded, on the source and in the file that
 * declares it: a note that does not parse (`filter-annotation-invalid`), and
 * a note written where filters are not read (`filter-annotation-not-read`).
 * The package still loads. Drives `Package.create` on the worker path.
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
} from "../package_load/package_load_pool";
import { Package } from "./package";
import { writeTempPackage } from "../test_helpers/temp_package";

const ROWS = `duckdb.sql("select * from (values (1,'east'),(2,'west')) as t(id, region)")`;

describe("warnings for #(filter) notes the query path cannot apply", () => {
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
            prefix: "publisher-filter-notes-",
            manifest: { name: "pkg", description: "filter notes" },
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

   async function noteWarnings() {
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
      const pkg = await Package.create("env", "pkg", tempDir, config);
      return (pkg.getPackageMetadata().warnings ?? []).filter(
         (w) =>
            w.code === "filter-annotation-invalid" ||
            w.code === "filter-annotation-not-read",
      );
   }

   it("reports each malformed note, an error when it is required and a warning when it is not", async () => {
      write(
         "models/orders.malloy",
         `#(filter) dimension=region type=in
#(filter) name=bad dimension=region type=between
#(filter) name=tenant dimension=id type=equl required
source: orders is ${ROWS} extend { measure: n is count() }
`,
      );
      // A file that imports and extends the source declares no note: it
      // reports nothing, so each note is reported once, where it is written.
      write(
         "models/uses.malloy",
         `import { orders } from "orders.malloy"\n\nsource: east is orders extend { where: region = 'east' }\n`,
      );

      const found = await noteWarnings();

      expect(found).toHaveLength(2);
      const bad = found.find((w) => w.message?.includes("name=bad"));
      expect(bad).toMatchObject({
         model: "models/orders.malloy",
         subject: "orders",
         code: "filter-annotation-invalid",
         severity: "warn",
      });
      expect(bad!.message).toContain(
         "it is ignored and the source's other filters still apply",
      );
      const tenant = found.find((w) => w.message?.includes("name=tenant"));
      expect(tenant).toMatchObject({
         model: "models/orders.malloy",
         subject: "orders",
         code: "filter-annotation-invalid",
         severity: "error",
      });
      expect(tenant!.message).toContain(
         "the source answers no query until it is fixed",
      );
   });

   it("reports a malformed implicit note as an error, since the source refuses its queries", async () => {
      write(
         "models/orders.malloy",
         `#(filter) dimension=region type=in
#(filter) name=org dimension=id type=equl implicit
source: orders is ${ROWS} extend { measure: n is count() }
`,
      );

      const found = await noteWarnings();

      expect(found).toHaveLength(1);
      expect(found[0]).toMatchObject({
         subject: "orders",
         code: "filter-annotation-invalid",
         severity: "error",
      });
      expect(found[0]!.message).toContain(
         "has an implicit #(filter) annotation",
      );
      expect(found[0]!.message).toContain(
         "the source answers no query until it is fixed",
      );
   });

   it("reports a note written on the source's name, which filters are not read from", async () => {
      write(
         "models/orders.malloy",
         `source:
  #(filter) dimension=region type=in required
  orders is ${ROWS} extend { measure: n is count() }
`,
      );

      const found = await noteWarnings();

      expect(found).toHaveLength(1);
      expect(found[0]).toMatchObject({
         model: "models/orders.malloy",
         subject: "orders",
         code: "filter-annotation-not-read",
         severity: "warn",
      });
   });
});
