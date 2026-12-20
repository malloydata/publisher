// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A standalone run never mints a generation a committed run wrote at an
 * address, whether or not the address is still in the newest manifest: a
 * commit replaces its run's write records with its manifest, so a committed
 * generation is known only through the manifest of the run that committed it
 * (docs/design/stored-generations.md, K-E W5; issue #2830). Built end to end
 * on DuckDB.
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
import type { ManifestEntry } from "../domain/types";
import { MaterializationService } from "./materialization_service";

const ENV = "e1";
const ENV_ID = "env-1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

const MODEL = `source: ev is warehouse.table('ev')

#(materialize) name="sg_full"
source: ev_full is ev extend {
  measure: total is amt.sum()
}

#(materialize)
source: ev_auto is ev extend {
  measure: biggest is amt.max()
}
`;

/** {@link MODEL} without `ev_auto`. */
const WITHOUT_AUTO = MODEL.slice(
   0,
   MODEL.indexOf("#(materialize)\nsource: ev_auto"),
);

describe("a standalone run's generation after its address left the newest manifest", () => {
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
      ({ root, envPath, db, repo } = await openTempStorage("sgl-", {
         id: ENV_ID,
         name: ENV,
      }));
      writePackageFiles(
         path.join(envPath, "pa"),
         { "model.malloy": MODEL },
         { manifest: { name: "pa", description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      const warehouse = await env.getMalloyConnection("warehouse");
      await warehouse.runSQL(
         "CREATE TABLE ev AS SELECT * FROM (VALUES (DATE '2026-01-01', 100), (DATE '2026-01-02', 200)) AS t(d, amt)",
      );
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

   /** One standalone run of `source`, with no host instructions. */
   async function standalone(
      source: string,
      options: { forceRefresh?: boolean; reseed?: boolean } = {},
   ): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, "pa", {
         sourceNames: [source],
         ...options,
      } as never);
      return settled(created.id);
   }

   function entryOf(run: Materialization, source: string): ManifestEntry {
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const entry = Object.values(run.manifest?.entries ?? {}).find(
         (e) => e.sourceName === source,
      );
      expect(entry).toBeDefined();
      return entry!;
   }

   it("never mints a committed generation again after its source is removed and added back", async () => {
      const address = await addressOf("ev_auto");
      expect(entryOf(await standalone("ev_auto"), "ev_auto").generation).toBe(
         1,
      );

      // The source leaves the model, and a run commits without it.
      writePackageFiles(
         path.join(envPath, "pa"),
         { "model.malloy": WITHOUT_AUTO },
         { manifest: { name: "pa", description: "fixture" } },
      );
      await env.getPackage(parsePackageName("pa"), true);
      const without = await standalone("ev_full");
      expect(without.manifest?.entries?.[address]).toBeUndefined();

      // It comes back at the same address.
      writePackageFiles(
         path.join(envPath, "pa"),
         { "model.malloy": MODEL },
         { manifest: { name: "pa", description: "fixture" } },
      );
      await env.getPackage(parsePackageName("pa"), true);
      expect(await addressOf("ev_auto")).toBe(address);

      const next = entryOf(await standalone("ev_auto"), "ev_auto");
      expect(next.generation).toBe(2);
   }, 120_000);
});
