// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A standalone run mints a stored table's generation past every generation a
 * run recorded writing (its write records, domain/serving_line.ts), committed
 * or not: a build that swapped its table in and then failed before its
 * manifest committed never has its number minted again
 * (docs/design/stored-generations.md, K-E W5 and C4; issue #2784). Built end
 * to end on DuckDB, the commit failed as a crash after the swap leaves it.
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
import { writeRecordsIn, writtenGenerationsIn } from "../domain/serving_line";
import { MaterializationService } from "./materialization_service";
import { INTERRUPTED_RUN_ERROR } from "../../../storage/DatabaseInterface";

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
  measure: total is amt.sum()
}

#(materialize) name="sg_inc" refresh="incremental" watermark="d"
source: ev_inc is ev extend {
  measure: total is amt.sum()
}
`;

describe("a standalone run's generation after a build that swapped in and never committed", () => {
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
      ({ root, envPath, db, repo } = await openTempStorage("sgc-", {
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

   /**
    * Fail the next manifest commit, after every table of its run is built
    * and swapped in under its served name: what a crash between the swap
    * and the commit leaves in the run store.
    */
   function failNextCommit(): void {
      const committer = (
         service as unknown as {
            committer: { commit: (...args: unknown[]) => Promise<unknown> };
         }
      ).committer;
      const commit = committer.commit.bind(committer);
      committer.commit = async () => {
         committer.commit = commit;
         throw new Error("crashed after the swap, before the commit");
      };
   }

   function entryOf(run: Materialization, source: string): ManifestEntry {
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const entry = Object.values(run.manifest?.entries ?? {}).find(
         (e) => e.sourceName === source,
      );
      expect(entry).toBeDefined();
      return entry!;
   }

   it("never mints a full build's generation again", async () => {
      const address = await addressOf("ev_full");
      expect(entryOf(await standalone("ev_full"), "ev_full").generation).toBe(
         1,
      );

      failNextCommit();
      const crashed = await standalone("ev_full", { forceRefresh: true });
      expect(crashed.status).toBe("FAILED");
      // Its write records name the generation it wrote.
      expect(
         writeRecordsIn(crashed.metadata ?? null).filter(
            (r) => r.sourceEntityId === address,
         ),
      ).toEqual([
         expect.objectContaining({
            physicalTableName: "sg_full",
            generation: 2,
         }),
      ]);

      const next = entryOf(
         await standalone("ev_full", { forceRefresh: true }),
         "ev_full",
      );
      expect(next.generation).toBe(3);
   }, 120_000);

   it("never mints a full build's generation again when it was the address's first", async () => {
      failNextCommit();
      const crashed = await standalone("ev_full");
      expect(crashed.status).toBe("FAILED");

      const next = entryOf(await standalone("ev_full"), "ev_full");
      expect(next.generation).toBe(2);
   }, 120_000);

   it("never mints it again after the restart's reclaim drops the table and forgets its record", async () => {
      // A Publisher-named table no committed run names: the reclaim of a
      // swept run drops it, and forgets the target that recorded it.
      failNextCommit();
      const crashed = await standalone("ev_auto");
      expect(crashed.status).toBe("FAILED");
      // As the startup sweep settles a run the process died in.
      await repo.updateMaterialization(crashed.id, {
         error: INTERRUPTED_RUN_ERROR,
      } as never);
      await (
         service as unknown as {
            reclaimSweptRunTables: (env: string, pkg: string) => Promise<void>;
         }
      ).reclaimSweptRunTables(ENV, "pa");
      const reclaimed = await repo.getMaterializationById(crashed.id);
      // The reclaim dropped the table and forgot its target, not its number.
      expect(writeRecordsIn(reclaimed?.metadata ?? null)).toEqual([]);
      expect(writtenGenerationsIn(reclaimed?.metadata ?? null)).toEqual([
         { address: await addressOf("ev_auto"), generation: 1 },
      ]);
      const crashedTable = writeRecordsIn(crashed.metadata ?? null)[0]!
         .physicalTableName;
      const warehouse = await env.getMalloyConnection("warehouse");
      const listed = await warehouse.runSQL(
         `SELECT count(*) AS n FROM information_schema.tables WHERE table_name = '${crashedTable}'`,
      );
      expect(Number(listed.rows[0]!.n)).toBe(0);

      const next = entryOf(await standalone("ev_auto"), "ev_auto");
      expect(next.generation).toBe(2);
   }, 120_000);

   it("never mints an incremental table's reseed generation again", async () => {
      const address = await addressOf("ev_inc");
      const seeded = entryOf(await standalone("ev_inc"), "ev_inc");
      expect(seeded.generation).toBe(1);

      failNextCommit();
      const crashed = await standalone("ev_inc", { reseed: true });
      expect(crashed.status).toBe("FAILED");
      // The rebuild was recorded, at the generation it wrote, before its swap.
      expect(
         writeRecordsIn(crashed.metadata ?? null).filter(
            (r) => r.sourceEntityId === address && r.rebuilt === true,
         ),
      ).toEqual([
         expect.objectContaining({
            physicalTableName: "sg_inc",
            generation: 2,
         }),
      ]);

      const next = entryOf(await standalone("ev_inc"), "ev_inc");
      expect(next.generation).toBe(3);
      // The swapped-in rebuild left no committed boundary in force, so the
      // next run builds in full rather than a delta onto it.
      expect(next.refresh).not.toBe("delta");
   }, 120_000);
});
