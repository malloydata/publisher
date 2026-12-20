// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// DEPRECATED FEATURE COVERAGE — delete together with `#(filter)` (see
// RELEASE_NOTES deprecations). Every test in this file is about that
// deprecated feature.

/**
 * A `#(filter)` note the query path cannot apply as written is reported in
 * `getPackageMetadata().warnings`, coded by the route registry, on the source
 * and in the file that declares it: `filter-unparseable`,
 * `filter-unknown-key` and `filter-bad-value` (a bad value, a note where
 * nothing reads it, a malformed `required` or `implicit` note that makes the
 * source refuse its queries). The route's enforcement is `warn`, so the
 * package still loads. Drives `Package.create` on the worker path.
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
import { byNewCode } from "../../test_helpers/new_code";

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
      // The route's deprecation warning is not a note finding. Read by the
      // 0.29 code, which 0.29.x lists after the 0.28 one (byNewCode).
      return (pkg.getPackageMetadata().warnings ?? [])
         .map(byNewCode)
         .filter(
            (w) =>
               w.code?.startsWith("filter-") && w.code !== "filter-deprecated",
         );
   }

   it("reports each malformed note, and an error beside a required one, whose source refuses its queries", async () => {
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

      const of = (name: string) =>
         found
            .filter((w) => w.message?.includes(`name=${name}`))
            .map((w) => [w.code, w.severity]);
      expect(of("bad")).toEqual([["filter-bad-value", "warn"]]);
      expect(of("tenant").sort()).toEqual([
         ["filter-bad-value", "error"],
         ["filter-bad-value", "warn"],
      ]);
      expect(found.every((w) => w.model === "models/orders.malloy")).toBe(true);
      expect(found.every((w) => w.subject === "orders")).toBe(true);
      expect(found.find((w) => w.severity === "error")?.message).toContain(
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

      const error = found.filter((w) => w.severity === "error");
      expect(error).toHaveLength(1);
      expect(error[0]).toMatchObject({
         subject: "orders",
         code: "filter-bad-value",
      });
      expect(error[0]!.message).toContain(
         "has an implicit #(filter) annotation",
      );
      expect(error[0]!.message).toContain(
         "the source answers no query until it is fixed",
      );
   });

   it("reports a note written on the source's name, which filters are not read from, as filter-misplaced", async () => {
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
         code: "filter-misplaced",
         severity: "warn",
      });
   });

   it.each([
      [
         "a key it does not read",
         "#(filter) dimension=region type=in colour=red",
         "filter-unknown-key",
      ],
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
            code: "filter-misplaced",
            severity: "warn",
            subject: "orders.r",
         }),
      ]);
      expect(found[0]!.message).toContain("notebook filter-bar setting");
      expect(found[0]!.message).toContain("docs/reports.md");
      expect(found[0]!.message).toContain("given:");
   });

   it("explains a refusing note written in a .malloynb cell", async () => {
      write(
         "book.malloynb",
         `>>>malloy
#(filter) name=tenant dimension=id type=equl required
source: orders is ${ROWS} extend { measure: n is count() }
`,
      );
      const found = await noteWarnings();
      expect(
         found
            .filter((w) => w.severity === "error")
            .map((w) => [w.model, w.subject, w.code]),
      ).toEqual([["book.malloynb", "orders", "filter-bad-value"]]);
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
