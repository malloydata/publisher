// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run's record of each table it builds (`materialization_targets`),
 * through a real Environment and MaterializationService on DuckDB, read back
 * as `get-materialization`'s `targets`: every stored table the run builds
 * ends `swapped` with its entry and the staging name it was built under, and
 * a table whose build failed ends `failed`.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as path from "path";
import { MaterializationController } from "../../src/controller/materialization.controller";
import { Environment } from "../../src/service/environment/environment";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import type { ResourceRepository } from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { stagingNameOf } from "../../src/service/materialization/run/build_table_names";

setDefaultTimeout(120_000);

const ENV = "e1";
const PKG = "pkg";

// `broken` compiles, and its CTAS fails: the cast fails on its one row.
const MODEL = `##! experimental.persistence
#(materialize)
source: by_k is duckdb.sql("""SELECT 1 AS k""")

#(materialize)
source: broken is duckdb.sql("""SELECT CAST('x' AS INTEGER) AS k""")
`;

describe("a run's targets", () => {
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: (() => void) | undefined;

   beforeEach(async () => {
      let envPath: string;
      ({ root, envPath, db, repo } = await openTempStorage("mz-targets-", {
         id: "env-1",
         name: ENV,
      }));
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore?.();
      await __setPackageLoadPoolForTests(null);
   });

   async function settle(id: string): Promise<void> {
      const deadline = Date.now() + 100_000;
      for (;;) {
         const m = await repo.getMaterializationById(id);
         if (
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
               m?.status ?? "",
            )
         ) {
            return;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((r) => setTimeout(r, 50));
      }
   }

   it("records each table's build to its end, and get-materialization answers it", async () => {
      const created = await service.createMaterialization(ENV, PKG, {});
      await settle(created.id);
      const run = await new MaterializationController(
         service,
      ).getMaterialization(ENV, PKG, created.id);
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const byName = Object.fromEntries(
         run.targets.map((t) => [
            (t.entry as { sourceName?: string } | undefined)?.sourceName ??
               t.physicalTableName,
            t,
         ]),
      );
      const built = run.targets.find((t) => t.phase === "swapped");
      expect(built).toBeDefined();
      expect(built).toMatchObject({
         kind: "stored",
         phase: "swapped",
         statementHandles: { connectionName: "duckdb" },
      });
      expect(built!.address).toBe(built!.sourceEntityId);
      // Its generation's own staging name (build_table_names.ts).
      expect(built!.stagingTableName).toBe(
         stagingNameOf(
            built!.physicalTableName,
            built!.sourceEntityId,
            built!.generation!,
         ),
      );
      expect(built!.generation).toBeGreaterThanOrEqual(1);
      expect(built!.entry).toMatchObject({
         sourceEntityId: built!.sourceEntityId,
         sourceName: "by_k",
         generation: built!.generation,
      });
      expect(byName.by_k === built).toBe(true);

      const failed = run.targets.filter((t) => t.phase === "failed");
      expect(failed).toHaveLength(1);
      expect(failed[0].entry).toBeUndefined();
      expect(run.targets).toHaveLength(2);
      // A listing carries none.
      const [listed] = await new MaterializationController(
         service,
      ).listMaterializations(ENV, PKG);
      expect("targets" in listed).toBe(false);
   });
});
