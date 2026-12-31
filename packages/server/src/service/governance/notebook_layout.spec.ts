// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Notebooks written as a tile layout (`## artifact { layout="linear" tiles=[…] }`)
 * and the kind-from-tag rule, driven through `Package.create` on the
 * package-load worker pool, the way a real load runs.
 */
import { unrecordedAudit } from "./access_record";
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
import * as os from "os";
import * as path from "path";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../package/load/package_load_pool";
import { attachedCells } from "../../test_helpers/attached_cells";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";

/** The grid reports a package lists. */
const gridReports = (pkg: Package) =>
   pkg.listReports().filter((report) => report.layout === "grid");

const SOURCE =
   `source: base is duckdb.sql("select 1 as id, 'x' as label") extend {\n` +
   `   measure: n is count()\n` +
   `   view: by_label is { group_by: label  aggregate: n }\n` +
   `}\n`;

const LAYOUT =
   `## artifact { layout="linear" title="Tour" tiles=["intro" { kind="text" }, "base -> by_label"] }\n` +
   SOURCE +
   `\n##|(markdown) intro\n# Welcome\n\nRead **this** first.\n|##\n`;

describe("notebooks written as tiles (worker path)", () => {
   let tempDir: string;
   let pool: PackageLoadPool;

   beforeAll(async () => {
      pool = new PackageLoadPool(1);
      await __setPackageLoadPoolForTests(pool);
   });

   afterAll(async () => {
      await __setPackageLoadPoolForTests(null);
   });

   beforeEach(() => {
      tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-nb-layout-"));
      fs.mkdirSync(path.join(tempDir, "notebooks"));
      fs.mkdirSync(path.join(tempDir, "dashboards"));
      fs.writeFileSync(
         path.join(tempDir, "publisher.json"),
         JSON.stringify({ name: "pkg" }),
      );
   });

   afterEach(() => {
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   const write = (rel: string, text: string) =>
      fs.writeFileSync(path.join(tempDir, rel), text);

   async function withPackage(run: (pkg: Package) => Promise<void>) {
      const { MalloyConfig, FixedConnectionMap } = await import(
         "@malloydata/malloy"
      );
      const { DuckDBConnection } = await import("@malloydata/db-duckdb");
      const duckdb = new DuckDBConnection("duckdb", ":memory:");
      const malloyConfig = new MalloyConfig({ connections: {} });
      malloyConfig.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
      try {
         await run(
            await packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: tempDir,
               connections: malloyConfig,
            }),
         );
      } finally {
         await duckdb.close();
      }
   }

   const warningsOf = (pkg: Package, model: string) =>
      (pkg.getPackageMetadata().warnings ?? []).filter(
         (warning) => warning.model === model,
      );

   it("serves the layout on the report GET: text tile body, one column, linear", async () => {
      write("notebooks/tour.malloy", LAYOUT);
      await withPackage(async (pkg) => {
         expect(pkg.getReportLayout("notebooks/tour.malloy")).toBe("linear");
         expect(await pkg.getReport("notebooks/tour.malloy")).toMatchObject({
            layout: "linear",
            path: "notebooks/tour.malloy",
            title: "Tour",
            dashboardColumns: 1,
            tiles: [
               {
                  kind: "text",
                  name: "intro",
                  markdown: "# Welcome\n\nRead **this** first.",
               },
               { kind: "query", query: "base -> by_label" },
            ],
         });
      });
   });

   it("serves the same layout when the artifact tag is a multi-line ##| block", async () => {
      write(
         "notebooks/tour.malloy",
         LAYOUT.replace(
            /^## artifact .*\n/,
            `##| artifact { layout="linear" title="Tour"\n  tiles=[\n    "intro" { kind="text" },\n    "base -> by_label"\n  ]\n}\n|##\n`,
         ),
      );
      await withPackage(async (pkg) => {
         expect(pkg.getReportLayout("notebooks/tour.malloy")).toBe("linear");
         expect(await pkg.getReport("notebooks/tour.malloy")).toMatchObject({
            layout: "linear",
            title: "Tour",
            tiles: [
               { kind: "text", name: "intro" },
               { kind: "query", query: "base -> by_label" },
            ],
         });
         expect(warningsOf(pkg, "notebooks/tour.malloy")).toEqual([]);
      });
   });

   it("synthesizes cells from the tiles, in tile order, after the file's definitions", async () => {
      write("notebooks/tour.malloy", LAYOUT);
      await withPackage(async (pkg) => {
         const cells = attachedCells(pkg.getModel("notebooks/tour.malloy"));
         expect(cells.map((cell) => [cell.kind, cell.text])).toEqual([
            ["definition", SOURCE.trimEnd()],
            ["markdown", "# Welcome\n\nRead **this** first."],
            ["query", "run: base -> by_label"],
         ]);
      });
   });

   it("runs a synthesized query cell through the query endpoint", async () => {
      write("notebooks/tour.malloy", LAYOUT);
      await withPackage(async (pkg) => {
         const model = pkg.getModel("notebooks/tour.malloy")!;
         const cell = attachedCells(model)[2];
         expect(cell?.kind).toBe("query");
         const result = await model.runQuery(unrecordedAudit(), {
            query: cell?.text ?? "",
         });
         expect(result.compactResult).toEqual([{ label: "x", n: 1 }]);
      });
   });

   it("is a notebook, not a dashboard: unlisted as one, and listed as linear", async () => {
      write("notebooks/tour.malloy", LAYOUT);
      await withPackage(async (pkg) => {
         expect(gridReports(pkg)).toEqual([]);
         expect(
            pkg
               .listReports()
               .filter((report) => report.layout === "linear")
               .map((report) => report.path),
         ).toEqual(["notebooks/tour.malloy"]);
      });
   });

   it("serves no report for a file written as `run:` cells, and says why", async () => {
      write(
         "notebooks/cells.malloy",
         `## artifact { layout="linear" }\n${SOURCE}run: base -> by_label\n`,
      );
      await withPackage(async (pkg) => {
         expect(pkg.isServedReport("notebooks/cells.malloy")).toBe(false);
         expect(await pkg.getReport("notebooks/cells.malloy")).toBeUndefined();
         expect(pkg.getModel("notebooks/cells.malloy")!.isNotebook()).toBe(
            false,
         );
         expect(pkg.getPackageMetadata().warnings).toContainEqual(
            expect.objectContaining({
               model: "notebooks/cells.malloy",
               code: "report-cells-removed",
               severity: "error",
            }),
         );
      });
   });

   it("serves a notebook with no tiles yet as a layout", async () => {
      write(
         "notebooks/empty.malloy",
         `## artifact { layout="linear" tiles=[] }\n${SOURCE}`,
      );
      await withPackage(async (pkg) => {
         expect((await pkg.getReport("notebooks/empty.malloy"))?.tiles).toEqual(
            [],
         );
      });
   });

   it("lints the layout like a dashboard: an unresolved tile is an error, a stray run: is reported", async () => {
      write(
         "notebooks/tour.malloy",
         LAYOUT.replace("base -> by_label", "base -> missing") +
            "run: base -> by_label\n",
      );
      await withPackage(async (pkg) => {
         const messages = warningsOf(pkg, "notebooks/tour.malloy").map(
            (warning) => warning.message,
         );
         expect(messages).toEqual(
            expect.arrayContaining([
               expect.stringContaining(
                  'tile "base -> missing" does not resolve',
               ),
               expect.stringContaining("a `run:` is never shown"),
            ]),
         );
      });
   });

   it("serves the layout the tag names, whichever folder holds the file", async () => {
      write(
         "dashboards/in_dashboards.malloy",
         LAYOUT.replace("Tour", "Misfiled"),
      );
      write(
         "notebooks/in_notebooks.malloy",
         `## artifact { layout="grid" tiles=["base -> by_label"] }\n${SOURCE}`,
      );
      await withPackage(async (pkg) => {
         expect(pkg.getReportLayout("dashboards/in_dashboards.malloy")).toBe(
            "linear",
         );
         expect(pkg.getReportLayout("notebooks/in_notebooks.malloy")).toBe(
            "grid",
         );
         expect(gridReports(pkg).map((d) => d.path)).toEqual([
            "notebooks/in_notebooks.malloy",
         ]);
         expect(
            (await pkg.getReport("dashboards/in_dashboards.malloy"))?.layout,
         ).toBe("linear");
      });
   });

   // Ported from "one dashboard per name": identity is the path, so two
   // reports sharing a basename are both served, and neither shadows the
   // other (`docs/reports-design.md` §3).
   it("serves two reports that share a basename, both, by path", async () => {
      const dashboard = `## artifact { tiles=["base -> by_label"] }\n${SOURCE}`;
      write("dashboards/same.malloy", dashboard);
      write(
         "notebooks/same.malloy",
         dashboard.replace("{ tiles", '{ layout="grid" tiles'),
      );
      await withPackage(async (pkg) => {
         expect(pkg.listReports().map((r) => r.path)).toEqual([
            "dashboards/same.malloy",
            "notebooks/same.malloy",
         ]);
         expect(warningsOf(pkg, "notebooks/same.malloy")).toEqual([]);
      });
   });
});
