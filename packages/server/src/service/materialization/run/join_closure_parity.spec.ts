// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query-shaped `#(materialize)` source over a stored parent reads every
 * stored source it reaches through the parent's joins, whatever lies
 * between: a live source between two joins is walked through, not stopped
 * at, and a file that declares only live sources is passed through. Two
 * reads stay on the origin, and neither refuses the source: a stored
 * source joined with arguments, whose table holds only its defaults' rows,
 * and a source in a file that is not planned (under a dot-directory). Each
 * shape builds, reads exactly the listed tables, and, where one of them is
 * withheld, a strict build fails closed naming it.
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
const PARAMS = "##! experimental.parameters\n";
const ORDERS = `source: orders is warehouse.sql("""
  SELECT * FROM (VALUES
    (1, DATE '2026-01-01', 100), (2, DATE '2026-01-01', 50),
    (3, DATE '2026-01-02', 200), (4, DATE '2026-01-03', 10)
  ) AS t(order_id, order_date, amount)
""")
`;
const E = `#(materialize) name="jc_e"
source: e is orders -> { group_by: order_date; aggregate: e_rows is count() }
`;
const DIM = `#(materialize) name="jc_dim"
source: dim is orders -> { group_by: order_date; aggregate: dim_rows is count() }
`;
const DIM_E = `#(materialize) name="jc_dim"
source: dim is orders -> { group_by: order_date; aggregate: dim_rows is count() } extend {
  join_one: x is e on order_date = x.order_date
}
`;
const COUNTS = `#(materialize) name="jc_counts"
source: counts is orders -> { group_by: order_date; aggregate: order_count is count() } extend {
  join_one: d is dim on order_date = d.order_date
}
`;
const MID = `source: counts is orders -> { group_by: order_date; aggregate: order_count is count() } extend {
  join_one: d is dim on order_date = d.order_date
}
`;
const LIVE_COUNTS = `source: counts is orders -> { group_by: order_date; aggregate: order_count is count() }
`;
const DAILY = `#(materialize) name="jc_daily"
source: daily is orders -> { group_by: order_date; aggregate: total_amount is amount.sum() } extend {
  join_one: c is counts on order_date = c.order_date
}
`;
const ONE_HOP = `#(materialize) name="jc_rollup"
source: rollup is daily -> { aggregate: grand_total is total_amount.sum(), orders is c.order_count.sum() }
`;
const TWO_HOPS = `#(materialize) name="jc_rollup"
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
    dims is c.d.dim_rows.sum()
}
`;
const THREE_HOPS = `#(materialize) name="jc_rollup"
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    dims is c.d.dim_rows.sum()
    es is c.d.x.e_rows.sum()
}
`;
const DIM_WITH_ARGS = `#(materialize) name="jc_dimp"
source: dimp(k::number is 0) is orders extend {
  where: amount > k
  dimension: order_count is 1
}
`;

const SHAPES: {
   label: string;
   files: Record<string, string>;
   /** The tables the query's build reads, besides its own. */
   reads: string[];
   /** The one a strict build is denied, and must fail closed naming. */
   strictMissing?: string;
}[] = [
   {
      label: "a live source between the joins, in the parent's file",
      files: {
         "base.malloy": `${HEAD}${ORDERS}${DIM}${MID}${DAILY}`,
         "model.malloy": `${HEAD}import "base.malloy"\n${TWO_HOPS}`,
      },
      reads: ["jc_daily", "jc_dim"],
      strictMissing: "dim",
   },
   {
      label: "a live source between the joins, in a file of its own",
      files: {
         "dim.malloy": `${HEAD}${ORDERS}${DIM}`,
         "mid.malloy": `${HEAD}import "dim.malloy"\n${MID}`,
         "daily.malloy": `${HEAD}import "dim.malloy"\nimport "mid.malloy"\n${DAILY}`,
         "model.malloy": `${HEAD}import "daily.malloy"\n${TWO_HOPS}`,
      },
      reads: ["jc_daily", "jc_dim"],
      strictMissing: "dim",
   },
   {
      label: "the parent beside the query, each joined source in its own file",
      files: {
         "dim.malloy": `${HEAD}${ORDERS}${DIM}`,
         "counts.malloy": `${HEAD}import "dim.malloy"\n${COUNTS}`,
         "model.malloy": `${HEAD}import "dim.malloy"\nimport "counts.malloy"\n${DAILY}${TWO_HOPS}`,
      },
      reads: ["jc_counts", "jc_daily", "jc_dim"],
      strictMissing: "dim",
   },
   {
      label: "three joins deep, each in its own file, the parent beside the query",
      files: {
         "e.malloy": `${HEAD}${ORDERS}${E}`,
         "dim.malloy": `${HEAD}import "e.malloy"\n${DIM_E}`,
         "counts.malloy": `${HEAD}import "e.malloy"\nimport "dim.malloy"\n${COUNTS}`,
         "model.malloy": `${HEAD}import "e.malloy"\nimport "counts.malloy"\n${DAILY}${THREE_HOPS}`,
      },
      reads: ["jc_counts", "jc_daily", "jc_dim", "jc_e"],
      strictMissing: "e",
   },
   {
      label: "a stored source joined with arguments, read from its origin",
      files: {
         "base.malloy": `${HEAD}${PARAMS}${ORDERS}${DIM_WITH_ARGS}${DAILY.replace("c is counts", "c is dimp(k is 0)")}`,
         "model.malloy": `${HEAD}${PARAMS}import "base.malloy"\n${ONE_HOP}`,
      },
      reads: ["jc_daily"],
   },
   {
      label: "a joined source under a dot-directory, read from its origin",
      files: {
         ".shared/c.malloy": `${HEAD}${ORDERS}${LIVE_COUNTS}`,
         "daily.malloy": `${HEAD}import ".shared/c.malloy"\n${DAILY}`,
         "model.malloy": `${HEAD}import "daily.malloy"\n${ONE_HOP}`,
      },
      reads: ["jc_daily"],
   },
];

for (const shape of SHAPES) {
   describe(`a query over a stored parent, through its joins: ${shape.label}`, () => {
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
         ({ root, envPath, db, repo } = await openTempStorage("jc-", {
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

      it("depends on and builds over every stored table the joins reach", async () => {
         const plan = await planned();
         const nameOf = new Map(
            Object.values(plan.sources).map((p) => [p.sourceID, p.name]),
         );
         const rollup = plan.graphs
            .flatMap((g) => g.nodes.flat())
            .find((n) => nameOf.get(n.sourceID) === "rollup");
         expect(
            (rollup?.dependsOn ?? []).map((id) => nameOf.get(id)).sort(),
         ).toEqual(shape.reads.map((t) => t.replace(/^jc_/, "")).sort());
         const created = await service.createMaterialization(ENV, "pa", {});
         const built = await settled(created.id);
         expect(built.status).toBe("MANIFEST_FILE_READY");
         const entry = Object.values(built.manifest?.entries ?? {}).find(
            (e) => e.sourceName === "rollup",
         );
         expect(
            (entry?.builtFrom ?? []).map((u) => u.physicalTableName).sort(),
         ).toEqual(shape.reads);
      }, 120_000);

      it("fails a strict build closed when a table it reads is withheld", async () => {
         if (shape.strictMissing === undefined) return;
         const created = await service.createMaterialization(ENV, "pa", {});
         const built = await settled(created.id);
         const entries = Object.values(built.manifest?.entries ?? {});
         const plan = await planned();
         const sourceOf = (name: string) =>
            Object.values(plan.sources).find((p) => p.name === name)!;
         const referenceManifest = shape.reads
            .map((t) => t.replace(/^jc_/, ""))
            .filter((name) => name !== shape.strictMissing)
            .map((name) => ({
               sourceEntityId: sourceOf(name).sourceEntityId,
               physicalTableName: entries.find((e) => e.sourceName === name)!
                  .physicalTableName,
               connectionName: "warehouse",
            }));
         const strict = await service.createMaterialization(ENV, "pa", {
            buildInstructions: [
               {
                  sourceEntityId: sourceOf("rollup").sourceEntityId,
                  physicalTableName: "jc_rollup__g2",
                  materializedTableId: "mt-jc-rollup-g2",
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
               new RegExp(
                  `its persisted upstream '${shape.strictMissing}' \\(.*\\.malloy\\) has no table this build can read`,
               ),
            ),
         ]);
      }, 120_000);
   });
}
