// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table's build instruction names the host's `generation` for the
 * build, and the entry the build produces carries it back at the top level.
 * Required: an instruction without one is refused. A reference's
 * `generation` is carried with it, and names the build its readers read.
 * Built end to end on DuckDB.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
import { BuildInstructionsInvalidError } from "../../../errors";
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
import type { ManifestEntry, ManifestReference } from "../domain/types";
import { withInstructedGeneration } from "./instructed_build";
import { MaterializationService } from "./materialization_service";

const ENV = "e1";
const ENV_ID = "env-1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

const MODEL = `##! experimental { persistence }
source: orders is warehouse.sql("""
  SELECT * FROM (VALUES
    (DATE '2026-01-01', 100), (DATE '2026-01-02', 200)
  ) AS t(order_date, amount)
""")

#(materialize) name="sg_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

#(materialize) name="sg_rollup"
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}
`;

/** Fields that differ between any two builds of one table. */
const PER_BUILD = new Set(["builtAt", "buildDurationMs", "dataAsOf"]);

describe("a stored table's instruction generation", () => {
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
      ({ root, envPath, db, repo } = await openTempStorage("sg-", {
         id: ENV_ID,
         name: ENV,
      }));
      writePackageFiles(
         path.join(envPath, "pa"),
         { "model.malloy": MODEL },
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

   async function addressOf(name: string): Promise<string> {
      const pkg = await env.getPackage(parsePackageName("pa"), false);
      const planned = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (p) => p.name === name,
      );
      return planned!.sourceEntityId;
   }

   /** One orchestrated run of `daily` into `table`, with `generation` if given. */
   async function buildDaily(
      table: string,
      generation?: unknown,
   ): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, "pa", {
         buildInstructions: [
            {
               sourceEntityId: await addressOf("daily"),
               physicalTableName: table,
               materializedTableId: `mt-${table}`,
               realization: "COPY",
               ...(generation !== undefined ? { generation } : {}),
            },
         ],
      } as never);
      return settled(created.id);
   }

   function entryNamed(run: Materialization, name: string): ManifestEntry {
      const entry = Object.values(run.manifest?.entries ?? {}).find(
         (e) => e.sourceName === name,
      );
      expect(entry).toBeDefined();
      return entry!;
   }

   /** An entry without the fields every build sets afresh. */
   function stable(entry: ManifestEntry): Record<string, unknown> {
      return Object.fromEntries(
         Object.entries(entry).filter(([k]) => !PER_BUILD.has(k)),
      );
   }

   it("builds, and writes it back as the entry's top-level generation", async () => {
      const run = await buildDaily("sg_daily__g7", 7);
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const entry = entryNamed(run, "daily");
      expect(entry.generation).toBe(7);
      expect(entry.extract).toBeUndefined();
   }, 120_000);

   it("refuses an instruction without one, before any build", async () => {
      let err: unknown;
      try {
         await buildDaily("sg_daily_plain");
      } catch (e) {
         err = e;
      }
      expect(err).toBeInstanceOf(BuildInstructionsInvalidError);
      expect(String((err as Error).message)).toContain(
         "carry no generation: a build instruction names the generation it builds",
      );
   }, 120_000);

   it("refuses one that is not an integer of 1 or more, before any build", async () => {
      for (const bad of [0, 1.5, "3"]) {
         let err: unknown;
         try {
            await service.createMaterialization(ENV, "pa", {
               buildInstructions: [
                  {
                     sourceEntityId: await addressOf("daily"),
                     physicalTableName: "sg_daily_bad",
                     materializedTableId: "mt-bad",
                     generation: bad,
                  },
               ],
            } as never);
         } catch (e) {
            err = e;
         }
         expect(err).toBeInstanceOf(BuildInstructionsInvalidError);
         expect(String((err as Error).message)).toContain(
            `name generation ${String(bad)}, which is not an integer of 1 or more`,
         );
      }
   }, 120_000);

   it("takes a reference's generation, carries it, and builds the same over it", async () => {
      const base = await buildDaily("sg_daily_ref", 5);
      expect(base.status).toBe("MANIFEST_FILE_READY");
      const daily = entryNamed(base, "daily");
      const rollupAddress = await addressOf("rollup");
      // Each its own build (its own generation): a re-sent generation of
      // the same build would answer "already built" (already_built.ts).
      const overReference = async (
         table: string,
         reference: ManifestReference,
         generation: number,
      ) => {
         const created = await service.createMaterialization(ENV, "pa", {
            buildInstructions: [
               {
                  sourceEntityId: rollupAddress,
                  physicalTableName: table,
                  materializedTableId: `mt-${table}`,
                  realization: "COPY",
                  generation,
               },
            ],
            referenceManifest: [reference],
         } as never);
         return settled(created.id);
      };
      const reference: ManifestReference = {
         sourceEntityId: daily.sourceEntityId,
         physicalTableName: daily.physicalTableName,
         connectionName: daily.connectionName,
         builtAt: daily.builtAt,
         builtAddress: daily.builtAddress,
         nativeSchema: daily.nativeSchema,
         dataAsOf: daily.dataAsOf,
         contract: daily.contract,
      };
      const plainRun = await overReference("sg_rollup_plain", reference, 1);
      const namedRun = await overReference(
         "sg_rollup_plain",
         {
            ...reference,
            generation: daily.generation,
         },
         2,
      );
      expect([plainRun.status, namedRun.status]).toEqual([
         "MANIFEST_FILE_READY",
         "MANIFEST_FILE_READY",
      ]);
      // The rollup built over the referenced table either way, alike but
      // for the build of it its builtFrom names.
      const plainRollup = entryNamed(plainRun, "rollup");
      const namedRollup = entryNamed(namedRun, "rollup");
      const {
         builtFrom: namedFrom,
         generation: namedGeneration,
         ...namedRest
      } = stable(namedRollup);
      const {
         builtFrom: plainFrom,
         generation: plainGeneration,
         ...plainRest
      } = stable(plainRollup);
      expect([plainGeneration, namedGeneration]).toEqual([1, 2]);
      expect(namedRest).toEqual(plainRest);
      expect(namedFrom).toEqual([
         { ...(plainFrom as object[])[0], generation: 5 },
      ]);
      expect(namedRollup.builtFrom?.map((b) => b.physicalTableName)).toEqual([
         "sg_daily_ref",
      ]);
      // Carried with the reference, as it came.
      expect(entryNamed(namedRun, "daily").generation).toBe(5);
   }, 120_000);
});

describe("the generation an instructed build writes back", () => {
   const built: ManifestEntry = {
      sourceEntityId: "orders",
      physicalTableName: "orders_v1",
   };

   it("is the instruction's for a full build and a delta", () => {
      for (const refresh of [undefined, "full", "delta"] as const) {
         const entry = { ...built, ...(refresh ? { refresh } : {}) };
         expect(withInstructedGeneration(entry, { generation: 4 })).toEqual({
            ...entry,
            generation: 4,
         });
      }
   });

   it("keeps the generation of the build that last wrote the table for a refresh that applied nothing", () => {
      const skipped: ManifestEntry = {
         ...built,
         refresh: "none",
         generation: 2,
      };
      expect(withInstructedGeneration(skipped, { generation: 4 })).toEqual(
         skipped,
      );
   });

   it("is the instruction's for a refresh that applied nothing over a build it cannot prove", () => {
      const skipped: ManifestEntry = { ...built, refresh: "none" };
      expect(withInstructedGeneration(skipped, { generation: 4 })).toEqual({
         ...skipped,
         generation: 4,
      });
   });

   it("is none when the instruction names none", () => {
      expect(withInstructedGeneration(built, {})).toEqual(built);
   });
});
