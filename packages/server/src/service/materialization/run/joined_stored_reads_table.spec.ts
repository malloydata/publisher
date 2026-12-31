// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source whose own `extend` joins another stored source
 * (`daily is orders -> { … } extend { join_one: c is counts … }`) carries
 * that join to every build that reads its table: `rollup is daily -> { …
 * c.order_count … }` reads `counts` through it. Its build source is the
 * source itself (`daily__mat is daily`), so its build copy re-roots `counts`
 * on its build source, as the base is, and the rollup's build reads
 * `counts`'s table. From 0.25.0 to 0.26.1 that build recomputed `counts`
 * from the warehouse instead, and a strict build with no table for `counts`
 * was not refused (#2637).
 *
 * Each shape below is built end to end on DuckDB. The proof is the rollup's
 * manifest entry: it read both tables (`builtFrom`), and its answer is
 * live's. A strict (orchestrated) build of the rollup with `daily` supplied
 * by reference and `counts` by nothing is refused naming `counts`: as on
 * 0.24.x in the parent's own file, and new (breaking) from a file that
 * imports it, where 0.24.x recomputed `counts` live. One of `daily` alone,
 * whose own build reads no join, is not.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
import { unrecordedAudit } from "../../governance/access_record";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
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
import { Environment } from "../../environment/environment";
import { parsePackageName } from "../../core/identity";
import { MaterializationService } from "./materialization_service";
import { heldModel } from "../../../test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

/** `orders` and `counts` (with `where` on its own `extend`, if any). */
function counted(where = ""): string {
   return `##! experimental { persistence }
source: orders is warehouse.sql("""
  SELECT * FROM (VALUES
    (1, DATE '2026-01-01', 100), (2, DATE '2026-01-01', 50),
    (3, DATE '2026-01-02', 200), (4, DATE '2026-01-03', 10)
  ) AS t(order_id, order_date, amount)
""")

#(materialize) name="js_counts"
source: counts is orders -> {
  group_by: order_date
  aggregate: order_count is count()
}${where ? ` extend { where: ${where} }` : ""}
`;
}

const DAILY = `
#(materialize) name="js_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  join_one: c is counts on order_date = c.order_date
}
`;

/** `counts` (with `where` on its own `extend`, if any) and `daily`, joining it. */
function stored(where = ""): string {
   return `${counted(where)}${DAILY}`;
}

/** `daily` in daily.malloy, joining `counts` imported from counts.malloy (#2648). */
function importedCounts(where = ""): Record<string, string> {
   return {
      "counts.malloy": counted(where),
      "daily.malloy": `##! experimental { persistence }
import "counts.malloy"
${DAILY}`,
   };
}

const ROLLUP = `
#(materialize) name="js_rollup"
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}
`;

/** Each shape, and the `orders` total live answers for it. */
const SHAPES: {
   label: string;
   files: Record<string, string>;
   orders: number;
}[] = [
   {
      label: "a join in the stored parent's extend",
      files: { "model.malloy": `${stored()}${ROLLUP}` },
      orders: 4,
   },
   {
      label: "a join to a filtered stored source",
      files: { "model.malloy": `${stored("order_count > 1")}${ROLLUP}` },
      orders: 2,
   },
   {
      label: "a join in an imported stored parent's file",
      files: {
         "base.malloy": stored(),
         "model.malloy": `##! experimental { persistence }
import "base.malloy"
${ROLLUP}`,
      },
      orders: 4,
   },
   {
      label: "a join to a stored source declared in another file",
      files: {
         ...importedCounts(),
         "model.malloy": `##! experimental { persistence }
import "daily.malloy"
${ROLLUP}`,
      },
      orders: 4,
   },
   {
      label: "a join to a filtered stored source declared in another file",
      files: {
         ...importedCounts("order_count > 1"),
         "model.malloy": `##! experimental { persistence }
import "daily.malloy"
${ROLLUP}`,
      },
      orders: 2,
   },
   {
      label: "a join to a stored source declared in another file, read in the parent's file",
      files: {
         ...importedCounts(),
         "model.malloy": `##! experimental { persistence }
import "counts.malloy"
${DAILY}${ROLLUP}`,
      },
      orders: 4,
   },
];

for (const shape of SHAPES) {
   describe(`a #(materialize) query over a stored parent through ${shape.label}`, () => {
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
         ({ root, envPath, db, repo } = await openTempStorage("js-", {
            id: ENV_ID,
            name: ENV,
         }));
         writePackageFiles(path.join(envPath, "pa"), shape.files, {
            manifest: { name: "pa", description: "fixture" },
         });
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

      async function orders(): Promise<unknown> {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const r = await (await heldModel(pkg, "model.malloy"))!.runQuery(
            unrecordedAudit(),
            {
               query: "run: rollup -> { select: orders }",
            },
         );
         return (r as unknown as { compactResult: { orders: unknown }[] })
            .compactResult[0]?.orders;
      }

      async function planned(name: string) {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const plan = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
            (p) => p.name === name,
         );
         expect(plan).toBeDefined();
         return plan!;
      }

      /** An orchestrated build of `name` alone, with `reference` supplied. */
      async function buildAlone(
         name: string,
         reference: { sourceEntityId: string; physicalTableName: string }[],
      ): Promise<Materialization> {
         const plan = await planned(name);
         const created = await service.createMaterialization(ENV, "pa", {
            buildInstructions: [
               {
                  sourceEntityId: plan.sourceEntityId,
                  physicalTableName: `js_${name}__g2`,
                  materializedTableId: `mt-js-${name}-g2`,
                  generation: 2,
                  realization: "COPY",
               },
            ],
            ...(reference.length > 0
               ? {
                    referenceManifest: reference.map((r) => ({
                       ...r,
                       connectionName: "warehouse",
                    })),
                 }
               : {}),
         } as never);
         return settled(created.id);
      }

      it("builds the rollup over both stored tables", async () => {
         const rollupPlan = await planned("rollup");
         expect(await orders()).toBe(shape.orders);
         const created = await service.createMaterialization(ENV, "pa", {});
         const built = await settled(created.id);
         expect(built.status).toBe("MANIFEST_FILE_READY");
         const entries = Object.values(built.manifest?.entries ?? {});
         const table = (n: string): string =>
            entries.find((e) => e.sourceName === n)?.physicalTableName ?? n;
         const rollup = entries.find((e) => e.sourceName === "rollup");
         expect(
            (rollup?.builtFrom ?? []).map((u) => u.physicalTableName).sort(),
         ).toEqual([table("counts"), table("daily")].sort());
         // The parent's own build reads no join: it is built from nothing
         // stored.
         expect(
            entries.find((e) => e.sourceName === "daily")?.builtFrom ?? [],
         ).toEqual([]);
         expect(await orders()).toBe(shape.orders);
         // The plan names both tables the rollup's build read (#2650): a
         // host that walks its edges supplies `counts` too, from any file.
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const buildPlan = pkg.getBuildPlan();
         const nameOf = new Map(
            Object.values(buildPlan?.sources ?? {}).map((p) => [
               p.sourceID,
               p.name,
            ]),
         );
         const node = (buildPlan?.graphs ?? [])
            .flatMap((g) => g.nodes.flat())
            .find((n) => n.sourceID === rollupPlan.sourceID);
         expect(
            (node?.dependsOn ?? []).map((id) => nameOf.get(id)).sort(),
         ).toEqual(["counts", "daily"]);
      }, 120_000);

      it("refuses an orchestrated build of the rollup with no table for the joined source", async () => {
         const daily = await planned("daily");
         const run = await buildAlone("rollup", [
            {
               sourceEntityId: daily.sourceEntityId,
               physicalTableName: "js_daily",
            },
         ]);
         // The strict render misses `counts`'s table, never recomputing it
         // from the warehouse (0.24.x did that for an importing file).
         expect(run.status).toBe("FAILED");
         expect(
            Object.values(run.manifest?.failures ?? {}).map((f) => f.reason),
         ).toEqual([
            expect.stringMatching(
               /its persisted upstream 'counts' \((base|model|counts)\.malloy\) has no table this build can read/,
            ),
         ]);
      }, 120_000);

      it("builds the parent alone with no table for the source it joins", async () => {
         // Its own build reads none of its reference joins, so carrying one
         // for its readers neither refuses it nor makes the join its input.
         const run = await buildAlone("daily", []);
         expect(run.status).toBe("MANIFEST_FILE_READY");
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const daily = await planned("daily");
         const node = (pkg.getBuildPlan()?.graphs ?? [])
            .flatMap((g) => g.nodes.flat())
            .find((n) => n.sourceID === daily.sourceID);
         expect(node?.dependsOn).toEqual([]);
      }, 120_000);
   });
}
