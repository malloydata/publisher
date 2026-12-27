// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// DEPRECATED FEATURE COVERAGE — delete together with `#(filter)` (see
// RELEASE_NOTES deprecations). Every test in this file is about that
// deprecated feature.

/**
 * A `#(filter)` note the query path cannot apply as written is reported in
 * `getPackageMetadata().warnings`, coded by the route registry, on the source
 * and in the file that declares it: `filter-unparseable`,
 * `filter-unknown-key` and `filter-invalid` (a bad value, a note where
 * nothing reads it, a malformed `required` or `implicit` note that makes the
 * source refuse its queries). A malformed note fails the load (annotation
 * decision D1) except `filter-unparseable` and the JSON filter-bar form on
 * a field, which warn. Drives `Package.create` on the worker path.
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
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import { writeTempPackage } from "../../test_helpers/temp_package";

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
      const pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "pkg",
         packagePath: tempDir,
         connections: config,
      });
      return (pkg.getPackageMetadata().warnings ?? []).filter((w) =>
         w.code?.startsWith("filter-"),
      );
   }

   async function loadError(): Promise<string> {
      try {
         await noteWarnings();
      } catch (error) {
         return (error as Error).message;
      }
      throw new Error("the package loaded");
   }

   it("fails the load on each malformed note, naming its line and code", async () => {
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

      const message = await loadError();
      expect(message).toContain("models/orders.malloy line 2:");
      expect(message).toContain("models/orders.malloy line 3:");
      expect(message).toContain("[filter-invalid]");
   });

   it("fails the load on a malformed implicit note", async () => {
      write(
         "models/orders.malloy",
         `#(filter) dimension=region type=in
#(filter) name=org dimension=id type=equl implicit
source: orders is ${ROWS} extend { measure: n is count() }
`,
      );

      const message = await loadError();
      expect(message).toContain("models/orders.malloy line 2:");
      expect(message).toContain("[filter-invalid]");
   });

   it("reports a note written on the source's name, which filters are not read from, as filter-invalid", async () => {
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
         code: "filter-invalid",
         severity: "warn",
      });
   });

   it("fails the load on a key it does not read", async () => {
      write(
         "models/orders.malloy",
         `#(filter) dimension=region type=in colour=red\nsource: orders is ${ROWS} extend { measure: n is count() }\n`,
      );
      const message = await loadError();
      expect(message).toContain("models/orders.malloy line 1:");
      expect(message).toContain("[filter-unknown-key]");
   });

   it.each([
      [
         "a note read as written that is not tag properties",
         "#(filter) dimension=region.code type=in",
         "filter-unparseable",
      ],
   ])("warns on %s, and the package loads", async (_what, note, code) => {
      write(
         "models/orders.malloy",
         `${note}\nsource: orders is ${ROWS} extend { measure: n is count() }\n`,
      );
      const found = await noteWarnings();
      expect(found.map((w) => [w.code, w.severity])).toContainEqual([
         code,
         "warn",
      ]);
   });

   it("names the JSON form on a field as a notebook filter-bar setting, pointing at a report", async () => {
      write(
         "models/orders.malloy",
         `source: orders is ${ROWS} extend {
  #(filter) {"type": "Star"}
  dimension: r is region
}
`,
      );
      const found = await noteWarnings();
      expect(found).toEqual([
         expect.objectContaining({
            code: "filter-invalid",
            severity: "warn",
            subject: "orders.r",
         }),
      ]);
      expect(found[0]!.message).toContain("notebook filter-bar setting");
      expect(found[0]!.message).toContain("docs/reports.md");
      expect(found[0]!.message).toContain("given:");
   });

   it("fails the load on a malformed note written in a .malloynb cell", async () => {
      write(
         "book.malloynb",
         `>>>malloy
#(filter) name=tenant dimension=id type=equl required
source: orders is ${ROWS} extend { measure: n is count() }
`,
      );
      const message = await loadError();
      expect(message).toContain("book.malloynb");
      expect(message).toContain("[filter-invalid]");
   });

   it("reads keys and flags in any case, with no finding", async () => {
      write(
         "models/orders.malloy",
         `#(filter) Dimension=region TYPE=in Required\nsource: orders is ${ROWS} extend { measure: n is count() }\n`,
      );
      expect(await noteWarnings()).toEqual([]);
   });

   it("reports nothing on a valid note beyond its deprecation", async () => {
      write(
         "models/orders.malloy",
         `#(filter) name="Region" dimension=region type=in implicit required\nsource: orders is ${ROWS} extend { measure: n is count() }\n`,
      );
      expect(await noteWarnings()).toEqual([]);
   });
});
