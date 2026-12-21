// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query-shaped `#(materialize)` source over a stored parent reads every
 * stored source the parent reaches through its joins, at any depth and in
 * any file: `rollup is daily -> { … c.d.dim_rows … }`, with `daily` joining
 * `counts` and `counts` joining `dim`, reads all three tables. Its build
 * depends on each (`dependsOn`), records each in `builtFrom`, and a strict
 * (orchestrated) build with no table for `dim` fails closed, naming it,
 * rather than recomputing `dim` from the warehouse.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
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

const ENV = "e1";
const ENV_ID = "env-1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

const HEAD = "##! experimental { persistence }\n";
const ORDERS = `source: orders is warehouse.sql("""
  SELECT * FROM (VALUES
    (1, DATE '2026-01-01', 100), (2, DATE '2026-01-01', 50),
    (3, DATE '2026-01-02', 200), (4, DATE '2026-01-03', 10)
  ) AS t(order_id, order_date, amount)
""")
`;
const DIM = `#(materialize) name="th_dim"
source: dim is orders -> { group_by: order_date; aggregate: dim_rows is count() }
`;
const COUNTS = `#(materialize) name="th_counts"
source: counts is orders -> { group_by: order_date; aggregate: order_count is count() } extend {
  join_one: d is dim on order_date = d.order_date
}
`;
const DAILY = `#(materialize) name="th_daily"
source: daily is orders -> { group_by: order_date; aggregate: total_amount is amount.sum() } extend {
  join_one: c is counts on order_date = c.order_date
}
`;
const ROLLUP = `#(materialize) name="th_rollup"
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
    dims is c.d.dim_rows.sum()
}
`;

const SHAPES: { label: string; files: Record<string, string> }[] = [
   {
      label: "all three in the parent's file, imported",
      files: {
         "base.malloy": `${HEAD}${ORDERS}${DIM}${COUNTS}${DAILY}`,
         "model.malloy": `${HEAD}import "base.malloy"\n${ROLLUP}`,
      },
   },
   {
      label: "the joined sources in a third file",
      files: {
         "counts.malloy": `${HEAD}${ORDERS}${DIM}${COUNTS}`,
         "daily.malloy": `${HEAD}import "counts.malloy"\n${DAILY}`,
         "model.malloy": `${HEAD}import "daily.malloy"\n${ROLLUP}`,
      },
   },
   {
      label: "the second hop in a fourth file",
      files: {
         "dim.malloy": `${HEAD}${ORDERS}${DIM}`,
         "counts.malloy": `${HEAD}import "dim.malloy"\n${COUNTS}`,
         "daily.malloy": `${HEAD}import "dim.malloy"\nimport "counts.malloy"\n${DAILY}`,
         "model.malloy": `${HEAD}import "daily.malloy"\n${ROLLUP}`,
      },
   },
];

for (const shape of SHAPES) {
   describe(`a query over a stored parent, two joins deep: ${shape.label}`, () => {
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
         ({ root, envPath, db, repo } = await openTempStorage("th-", {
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

      async function planned() {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         return pkg.getBuildPlan();
      }

      it("depends on and builds over every table the joins reach", async () => {
         const plan = await planned();
         const nameOf = new Map(
            Object.values(plan.sources).map((p) => [p.sourceID, p.name]),
         );
         const rollup = plan.graphs
            .flatMap((g) => g.nodes.flat())
            .find((n) => nameOf.get(n.sourceID) === "rollup");
         expect(
            (rollup?.dependsOn ?? []).map((id) => nameOf.get(id)).sort(),
         ).toEqual(["counts", "daily", "dim"]);
         const created = await service.createMaterialization(ENV, "pa", {});
         const built = await settled(created.id);
         expect(built.status).toBe("MANIFEST_FILE_READY");
         const entry = Object.values(built.manifest?.entries ?? {}).find(
            (e) => e.sourceName === "rollup",
         );
         expect(
            (entry?.builtFrom ?? []).map((u) => u.physicalTableName).sort(),
         ).toEqual(["th_counts", "th_daily", "th_dim"]);
      }, 120_000);

      it("fails a strict build closed when the second hop has no table", async () => {
         const created = await service.createMaterialization(ENV, "pa", {});
         const built = await settled(created.id);
         const entries = Object.values(built.manifest?.entries ?? {});
         const plan = await planned();
         const sourceOf = (name: string) =>
            Object.values(plan.sources).find((p) => p.name === name)!;
         const referenceManifest = ["daily", "counts"].map((name) => ({
            sourceEntityId: sourceOf(name).sourceEntityId,
            physicalTableName: entries.find((e) => e.sourceName === name)!
               .physicalTableName,
            connectionName: "warehouse",
         }));
         const strict = await service.createMaterialization(ENV, "pa", {
            buildInstructions: [
               {
                  sourceEntityId: sourceOf("rollup").sourceEntityId,
                  physicalTableName: "th_rollup__g2",
                  materializedTableId: "mt-th-rollup-g2",
                  realization: "COPY",
                  generation: 2,
               },
            ],
            referenceManifest,
         } as never);
         const run = await settled(strict.id);
         expect(run.status).toBe("FAILED");
         expect(
            Object.values(run.manifest?.failures ?? {}).map((f) => f.reason),
         ).toEqual([
            expect.stringMatching(
               /its persisted upstream 'dim' \(.*\.malloy\) has no table this build can read/,
            ),
         ]);
      }, 120_000);
   });
}
