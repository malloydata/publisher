// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A linear `.malloy` report's cells once discovery has attached them: its
 * definitions, then its tiles, the reader's refusal as the report's error, and
 * the two load paths agreeing. A file written as `run:` cells, the retired
 * format, is no report at all. Driven over a copy of
 * `tests/fixtures/notebooks-malloyyo/`, whose `notebooks/` holds one report
 * written as tiles (`layout.malloy`) and many written as cells.
 */
import { unrecordedAudit } from "./access_record";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ModelCompilationError, ModelNotFoundError } from "../../errors";
import { resetReportMetricsForTest } from "../reports/report_metrics";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../package/load/package_load_pool";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { type Model, ModelPolicy } from "../package/model";
import { modelFromFile } from "../../test_helpers/model_from_file";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";
import { attachedCells } from "../../test_helpers/attached_cells";

const FIXTURE_DIR = path.resolve(
   __dirname,
   "../../../tests/fixtures/notebooks-malloyyo",
);

const LAYOUT = "notebooks/layout.malloy";
const SETTINGS = "notebooks/settings.malloy";
const REFUSED = "notebooks/refused_tiles.malloy";

/** A query's rows, as plain objects keyed by column. */
function rowsOf(compactResult: unknown): Record<string, unknown>[] {
   return (compactResult ?? []) as Record<string, unknown>[];
}

describe("served linear report cells", () => {
   let tempDir: string;
   let pool: PackageLoadPool;
   let harness: MetricsHarness;
   let pkg: Package;
   /** The fixture files written as `run:` cells. */
   let cellFiles: string[];

   beforeAll(async () => {
      harness = await startMetricsHarness();
      resetReportMetricsForTest();
      pool = new PackageLoadPool(1);
      await __setPackageLoadPoolForTests(pool);
      tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-nb-cells-"));
      fs.cpSync(FIXTURE_DIR, tempDir, { recursive: true });
      cellFiles = fs
         .readdirSync(path.join(tempDir, "notebooks"))
         .map((file) => `notebooks/${file}`)
         .filter((p) => p !== LAYOUT);
      fs.writeFileSync(
         path.join(tempDir, SETTINGS),
         "##! experimental.givens\n" +
            '## artifact { layout="linear" autorun=@false givens { REGION=f\'EU\' } tiles=["orders -> kpis"] }\n' +
            'import "../models/orders.malloy"\n' +
            "given: REGION :: filter<string> is f''\n",
      );
      // A tiled report whose definitions the reader cannot hold as cells.
      fs.writeFileSync(
         path.join(tempDir, REFUSED),
         "##! experimental { givens compilerTestExperimentParse compilerTestExperimentTranslate }\n" +
            '## artifact { layout="linear" title="Refused" tiles=["orders -> kpis"] }\n' +
            'import "../models/orders.malloy"\n' +
            "\n" +
            ';;[ "a compiler test statement no notebook cell can hold" ]\n',
      );
      const { MalloyConfig } = await import("@malloydata/malloy");
      pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "notebooks-malloyyo",
         packagePath: tempDir,
         connections: new MalloyConfig({ connections: {} }),
      });
   });

   afterAll(async () => {
      await __setPackageLoadPoolForTests(null);
      fs.rmSync(tempDir, { recursive: true, force: true });
      resetReportMetricsForTest();
      await harness.shutdown();
   });

   const model = (modelPath: string) => {
      const found = pkg.getModel(modelPath);
      if (!found) throw new Error(`${modelPath} is not in the package`);
      return found;
   };

   it("refuses to read a linear .malloy report as cells", async () => {
      await expect(model(LAYOUT).getNotebook()).rejects.toThrow(
         ModelNotFoundError,
      );
   });

   it("attaches a report's definitions as cells, then its tiles in tile order", async () => {
      const cells = attachedCells(model(LAYOUT));
      expect(cells.map((cell) => [cell.type, cell.kind])).toEqual([
         ["code", "definition"],
         ["code", "definition"],
         ["markdown", "markdown"],
         ["code", "query"],
         ["code", "query"],
      ]);
      expect(cells[2].text).toContain("## How to read this page");
      expect(cells[3].text).toBe("run: orders_tiles -> headline");
      expect(pkg.getReportLayout(LAYOUT)).toBe("linear");
   });

   it("runs a tile cell's query on the report's path", async () => {
      const nb = model(LAYOUT);
      const text = attachedCells(nb)[4].text;
      const ran = await nb.runQuery(unrecordedAudit(), { query: text });
      expect(rowsOf(ran.compactResult).length).toBeGreaterThan(0);
   });

   it("attaches identical cells on the worker path and on Model.create", async () => {
      const { MalloyConfig } = await import("@malloydata/malloy");
      const { DuckDBConnection } = await import("@malloydata/db-duckdb");
      const duckdb = new DuckDBConnection("duckdb", ":memory:", tempDir);
      const config = new MalloyConfig({ connections: {} });
      const { FixedConnectionMap } = await import("@malloydata/malloy");
      config.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
      try {
         for (const modelPath of [LAYOUT, SETTINGS]) {
            const inProcess = await modelFromFile({
               packageName: "notebooks-malloyyo",
               packagePath: tempDir,
               modelPath,
               connections: config,
               policy: ModelPolicy.fixed({
                  queryBoundary: {
                     mode: "all",
                     exploresDeclared: false,
                     isQueryEntryPoint: true,
                     layout: "linear",
                  },
               }),
            });
            expect(
               inProcess.attachServedNotebookCells(
                  inProcess.getCompiledSourceText()!,
               ),
            ).toBe("ok");
            // The reader's fields; the live runnable and modelDef differ by compile.
            const read = (m: Model) =>
               attachedCells(m).map((cell) => ({
                  type: cell.type,
                  kind: cell.kind,
                  text: cell.text,
                  markdown: cell.markdown,
                  proseLines: cell.proseLines,
                  codeLine: cell.codeLine,
                  caption: cell.caption,
               }));
            const fromWorker = read(model(modelPath));
            expect(fromWorker.length).toBeGreaterThan(0);
            expect(read(inProcess)).toEqual(fromWorker);
            const query =
               fromWorker.find((cell) => cell.kind === "query")?.text ?? "";
            const givens =
               modelPath === SETTINGS ? { REGION: "EU" } : undefined;
            const a = await inProcess.runQuery(unrecordedAudit(), {
               query,
               givens,
            });
            const b = await model(modelPath).runQuery(unrecordedAudit(), {
               query,
               givens,
            });
            expect(rowsOf(a.compactResult)).toEqual(rowsOf(b.compactResult));
            expect(rowsOf(a.compactResult).length).toBeGreaterThan(0);
         }
      } finally {
         await duckdb.close();
      }
   });

   describe("a file written as `run:` cells", () => {
      it("is no report, and still serves as a model", async () => {
         expect(cellFiles.length).toBeGreaterThan(5);
         const reports = pkg.listReports().map((report) => report.path);
         for (const modelPath of cellFiles) {
            expect({ modelPath, served: reports.includes(modelPath) }).toEqual({
               modelPath,
               served: false,
            });
            expect(pkg.isServedReport(modelPath)).toBe(false);
            expect(model(modelPath).isNotebook()).toBe(false);
         }
         const compiled = await model(
            "notebooks/revenue_review.malloy",
         ).getModel();
         expect(compiled.sources?.map((source) => source.name)).toContain(
            "orders",
         );
      });

      it("is one error finding per file, naming the fix", () => {
         const findings = (pkg.getPackageMetadata().warnings ?? []).filter(
            (warning) => warning.code === "report-cells-removed",
         );
         expect(findings.map((f) => f.model).sort()).toEqual(
            [...cellFiles].sort(),
         );
         for (const finding of findings) {
            expect(finding.severity).toBe("error");
            expect(finding.message).toContain(
               "Fix: list its tiles in `tiles=[…]`",
            );
         }
      });

      it("is counted as an invalid file and a finding, never as a served report", async () => {
         expect(
            await harness.collectCounter(
               "publisher_report_lint_findings_total",
               { code: "report-cells-removed", severity: "error" },
            ),
         ).toBe(cellFiles.length);
         expect(
            await harness.collectCounter("publisher_reports_discovered_total", {
               layout: "linear",
            }),
         ).toBe(
            pkg.listReports().filter((report) => report.layout === "linear")
               .length,
         );
      });
   });

   describe("a report the reader refuses", () => {
      it("lists with the reader's error, naming the line", async () => {
         const listed = pkg
            .listReports()
            .find((report) => report.path === REFUSED);
         expect(listed?.error).toContain("Line 5:");
      });

      it("carries the reader's refusal as its error, the way a notebook that did not compile does, and no cells", async () => {
         const nb = model(REFUSED);
         expect(nb.getNotebookError()).toBeInstanceOf(ModelCompilationError);
         expect(attachedCells(nb)).toEqual([]);
      });

      it("is a package finding of severity error, counted at discovery", async () => {
         expect(pkg.getPackageMetadata().warnings).toContainEqual(
            expect.objectContaining({
               model: REFUSED,
               severity: "error",
               code: "report-cells-unreadable",
            }),
         );
         expect(
            await harness.collectCounter(
               "publisher_report_lint_findings_total",
               { code: "report-cells-unreadable", severity: "error" },
            ),
         ).toBe(1);
      });
   });
});
