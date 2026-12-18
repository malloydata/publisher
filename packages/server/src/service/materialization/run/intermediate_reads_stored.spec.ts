// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source whose query reads a stored parent, spelled `#@ persist` or
 * `#(materialize)`, through sources that are not stored (`mid is daily -> { select: * }`,
 * `rollup is mid -> { … }`) is built over the parent's table, as the direct
 * form (`rollup is daily -> { … }`) is: the build copy carries the sources
 * between them as written, over the parent re-rooted on its build source.
 * From 0.25.0 to 0.26.1 such a build recomputed the parent from the
 * warehouse instead (#2635).
 *
 * Each shape below is built end to end on DuckDB. The proof is the rollup's
 * manifest entry: it read the parent's table (`builtFrom`, `upstreamReuse`),
 * and its answer is live's. A strict (orchestrated) build of the rollup
 * alone, with no table for the parent, is refused naming it, as on 0.24.x,
 * where it recomputed the parent silently from 0.25.0. The plan names the
 * parent in the rollup's `dependsOn`, and the rollup's `CREATE TABLE` reads
 * the parent's table, never the warehouse.
 */

import { DuckDBConnection as MalloyDuckDB } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as path from "path";
import { unrecordedAudit } from "../../access_record";
import { __setPackageLoadPoolForTests } from "../../../package_load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { Environment } from "../../environment";
import { parsePackageName } from "../../identity";
import { MaterializationService } from "./materialization_service";

const ENV = "e1";
const ENV_ID = "env-1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

/** How each source is declared stored. */
type Spelling = "#@ persist" | "#(materialize)";

/** `daily`, stored, with `where` (if any) on its own `extend`. */
function head(spelling: Spelling, where = ""): string {
   return `##! experimental { persistence }
source: orders is warehouse.sql("""
  SELECT * FROM (VALUES
    (DATE '2026-01-01', 100), (DATE '2026-01-01', 50),
    (DATE '2026-01-02', 200), (DATE '2026-01-02', 25),
    (DATE '2026-01-03', 10)
  ) AS t(order_date, amount)
""")

${spelling} name="ir_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}${where ? ` extend { where: ${where} }` : ""}
`;
}

function rollupOver(base: string): string {
   return `
#(materialize) name="ir_rollup"
source: rollup is ${base} -> {
  aggregate: grand_total is total_amount.sum()
}
`;
}
const ROLLUP = rollupOver("mid");

/** `head()` as `base.malloy`, imported by `model.malloy`, which declares `tail`. */
function acrossFiles(base: string, tail: string): Record<string, string> {
   return {
      "base.malloy": base,
      "model.malloy": `##! experimental { persistence }
import "base.malloy"
${tail}`,
   };
}

/** Each shape over a parent of `spelling`, and the grand total live answers for it. */
const shapesOf = (
   spelling: Spelling,
): {
   label: string;
   text: string | Record<string, string>;
   total: number;
}[] => [
   {
      label: "the direct form (rollup is daily -> …)",
      text: `${head(spelling)}${rollupOver("daily")}`,
      total: 385,
   },
   {
      label: "a select: * intermediate",
      text: `${head(spelling)}source: mid is daily -> { select: * }\n${ROLLUP}`,
      total: 385,
   },
   {
      label: "a filtered intermediate",
      text: `${head(spelling)}source: mid is daily -> {
  where: total_amount > 100
  select: *
}
${ROLLUP}`,
      total: 375,
   },
   {
      label: "two intermediates",
      text: `${head(spelling)}source: wide is daily -> { select: * } extend {
  dimension: big_day is total_amount > 100
}
source: mid is wide -> { select: order_date, total_amount, big_day }
${ROLLUP}`,
      total: 385,
   },
   {
      label: "an intermediate over a filtered parent",
      text: `${head(spelling, "total_amount > 100")}source: mid is daily -> { select: * }\n${ROLLUP}`,
      total: 375,
   },
   {
      label: "an intermediate declared in the imported parent's file",
      text: acrossFiles(
         `${head(spelling)}source: mid is daily -> { select: * }\n`,
         ROLLUP,
      ),
      total: 385,
   },
   {
      label: "an intermediate in its own file over an imported parent",
      text: acrossFiles(
         head(spelling),
         `source: mid is daily -> { select: * }\n${ROLLUP}`,
      ),
      total: 385,
   },
];

for (const [spelling, shape] of (
   ["#@ persist", "#(materialize)"] as const
).flatMap((s) => shapesOf(s).map((shape) => [s, shape] as const))) {
   describe(`a stored query over a ${spelling} parent through ${shape.label}`, () => {
      let root: string;
      let envPath: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment;
      let service: MaterializationService;
      let restoreSettings: () => void;

      beforeEach(async () => {
         restoreSettings = installSettings({
            env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
         }).restore;
         await __setPackageLoadPoolForTests(null);
         ({ root, envPath, db, repo } = await openTempStorage("ir-", {
            id: ENV_ID,
            name: ENV,
         }));
         writePackageFiles(
            path.join(envPath, "pa"),
            typeof shape.text === "string"
               ? { "model.malloy": shape.text }
               : shape.text,
            { manifest: { name: "pa", description: "fixture" } },
         );
         env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
         await env.addPackage("pa");
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
      });

      afterEach(async () => {
         await env.closeAllConnections().catch(() => undefined);
         await disposeTempStorage({ db, root });
         restoreSettings();
         await __setPackageLoadPoolForTests(null);
      });

      async function build(): Promise<Materialization> {
         const created = await service.createMaterialization(ENV, "pa", {});
         return settled(created.id);
      }

      async function total(): Promise<unknown> {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const r = await pkg
            .getModel("model.malloy")!
            .runQuery(unrecordedAudit(), {
               query: "run: rollup -> { select: grand_total }",
            });
         return (r as unknown as { compactResult: { grand_total: unknown }[] })
            .compactResult[0]?.grand_total;
      }

      async function settled(id: string): Promise<Materialization> {
         const deadline = Date.now() + 60_000;
         for (;;) {
            const m = await repo.getMaterializationById(id);
            if (
               m &&
               ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
            ) {
               const running = (
                  service as unknown as {
                     runningAbortControllers: Map<string, unknown>;
                  }
               ).runningAbortControllers;
               while (running.has(id)) {
                  await new Promise((resolve) => setTimeout(resolve, 10));
               }
               return (await repo.getMaterializationById(id)) ?? m;
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
      }

      it("refuses an orchestrated build of the rollup alone, with no table for the parent", async () => {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const rollup = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
            (p) => p.name === "rollup",
         );
         const created = await service.createMaterialization(ENV, "pa", {
            buildInstructions: [
               {
                  sourceEntityId: rollup!.sourceEntityId,
                  physicalTableName: "ir_rollup__g2",
                  materializedTableId: "mt-ir-rollup-g2",
                  realization: "COPY",
               },
            ],
         } as never);
         const run = await settled(created.id);
         // As on 0.24.x: the strict render misses the parent's table, never
         // recomputing it from the warehouse.
         expect(run.status).toBe("FAILED");
         expect(
            Object.values(run.manifest?.failures ?? {}).map((f) => f.reason),
         ).toEqual([
            expect.stringMatching(
               /its persisted upstream 'daily' \((base|model)\.malloy\) has no table this build can read/,
            ),
         ]);
      }, 120_000);

      it("builds the rollup over the parent's table", async () => {
         expect(await total()).toBe(shape.total);
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const plan = pkg.getBuildPlan();
         const idOf = (name: string) =>
            Object.values(plan.sources).find((p) => p.name === name)!.sourceID;
         const rollupNode = plan.graphs
            .flatMap((g) => g.nodes.flat())
            .find((n) => n.sourceID === idOf("rollup"));
         expect(rollupNode?.dependsOn).toEqual([idOf("daily")]);
         // Every statement the warehouse runs, to read the rollup's CREATE.
         const statements: string[] = [];
         const common = Object.getPrototypeOf(MalloyDuckDB.prototype) as {
            runSQL: (sql: string, options?: unknown) => Promise<unknown>;
         };
         const runSQL = common.runSQL;
         const spy = spyOn(common, "runSQL").mockImplementation(async function (
            this: unknown,
            sql: string,
            options?: unknown,
         ) {
            statements.push(sql);
            return runSQL.call(this, sql, options);
         });
         let built: Materialization;
         try {
            built = await build();
         } finally {
            spy.mockRestore();
         }
         expect(built.status).toBe("MANIFEST_FILE_READY");
         const entries = Object.values(built.manifest?.entries ?? {});
         const daily = entries.find((e) => e.sourceName === "daily");
         const rollup = entries.find((e) => e.sourceName === "rollup");
         expect(daily?.physicalTableName).toBeDefined();
         expect({
            reuse: rollup?.upstreamReuse,
            from: (rollup?.builtFrom ?? []).map((u) => u.physicalTableName),
         }).toEqual({ reuse: "reused", from: [daily!.physicalTableName] });
         const create = statements.find((s) =>
            /^CREATE TABLE "ir_rollup/.test(s),
         );
         expect(create).toContain(`FROM "${daily!.physicalTableName}"`);
         expect(create).not.toContain("VALUES");
         expect(await total()).toBe(shape.total);
      }, 120_000);
   });
}
