// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An entry's generation is the build that last wrote its table: an
 * incremental refresh that applied nothing keeps the generation of the
 * build before it, whatever its own instruction named; a delta is a new
 * one. Built end to end on DuckDB, instructed as a host instructs.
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
import { splitManifestEntries } from "./manifest_loader";
import { MaterializationService } from "./materialization_service";

const ENV = "e1";
const ENV_ID = "env-1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

const MODEL = `source: ev is warehouse.table('ev')

#(materialize) name="sg_inc" refresh="incremental" watermark="d"
source: ev_inc is ev extend {
  measure: total is amt.sum()
}
`;

describe("an incremental stored table's generation", () => {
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
      ({ root, envPath, db, repo } = await openTempStorage("sgk-", {
         id: ENV_ID,
         name: ENV,
      }));
      writePackageFiles(
         path.join(envPath, "pa"),
         { "model.malloy": MODEL },
         { manifest: { name: "pa", description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      await warehouse(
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

   /** Run `sql` on the package's warehouse connection. */
   async function warehouse(sql: string): Promise<void> {
      const connection = await env.getMalloyConnection("warehouse");
      await connection.runSQL(sql);
   }

   /**
    * One instructed run of `ev_inc` into `sg_inc`, at `generation`, echoing
    * the ledger of the entry before it, as a host does.
    */
   async function buildInc(
      generation: number,
      prior?: ManifestEntry,
      referenced = false,
   ): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, "pa", {
         ...(referenced && prior
            ? {
                 referenceManifest: [
                    {
                       sourceEntityId: prior.sourceEntityId,
                       physicalTableName: prior.physicalTableName,
                       connectionName: prior.connectionName,
                       builtAt: prior.builtAt,
                       builtAddress: prior.builtAddress,
                       generation: prior.generation,
                       ledger: prior.ledger,
                    },
                 ],
              }
            : {}),
         buildInstructions: [
            {
               sourceEntityId: await addressOf("ev_inc"),
               physicalTableName: "sg_inc",
               materializedTableId: `mt-${generation}`,
               realization: "COPY",
               generation,
            },
         ],
         ledger: prior?.ledger ? [prior.ledger] : [],
      } as never);
      return settled(created.id);
   }

   /** Bind the manifest `run` wrote to the package, as a host binds it. */
   async function bind(run: Materialization): Promise<void> {
      const entries = run.manifest!.entries as Record<string, ManifestEntry>;
      await env.loadRunManifest({
         packageName: "pa",
         database: splitManifestEntries(entries, "test").tableNameManifest,
         extracts: entries,
         commit: async () => {},
      });
   }

   function entryOf(run: Materialization): ManifestEntry {
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const entry = Object.values(run.manifest?.entries ?? {}).find(
         (e) => e.sourceName === "ev_inc",
      );
      expect(entry).toBeDefined();
      return entry!;
   }

   it("keeps the generation that last wrote the table across a refresh that applied nothing, and takes a delta's", async () => {
      const first = await buildInc(1);
      const seeded = entryOf(first);
      expect(seeded.generation).toBe(1);
      await bind(first);

      // Nothing past the boundary for the next refresh to read.
      await warehouse("DELETE FROM ev");
      const second = await buildInc(2, seeded);
      const noop = entryOf(second);
      expect(noop.refresh).toBe("none");
      expect(noop.generation).toBe(1);
      await bind(second);

      await warehouse("INSERT INTO ev VALUES (DATE '2026-01-03', 300)");
      const delta = entryOf(await buildInc(3, noop));
      expect(delta.refresh).toBe("delta");
      expect(delta.generation).toBe(3);
   }, 120_000);

   it("keeps it when the run's reference names that build, though the worker bound none", async () => {
      const seeded = entryOf(await buildInc(1));
      expect(seeded.generation).toBe(1);
      // Never bound here: only the host's reference names the build.
      await warehouse("DELETE FROM ev");
      const noop = entryOf(await buildInc(2, seeded, true));
      expect(noop.refresh).toBe("none");
      expect(noop.generation).toBe(1);
   }, 120_000);

   it("mints a standalone run's generation per address, and keeps it across a refresh that applied nothing", async () => {
      const standalone = async () =>
         entryOf(
            await settled(
               (await service.createMaterialization(ENV, "pa", {} as never)).id,
            ),
         );
      const seeded = await standalone();
      expect(seeded.generation).toBe(1);
      await warehouse("INSERT INTO ev VALUES (DATE '2026-01-03', 300)");
      const delta = await standalone();
      expect(delta.refresh).toBe("delta");
      expect(delta.generation).toBe(2);
      await warehouse("DELETE FROM ev");
      const noop = await standalone();
      expect(noop.refresh).toBe("none");
      expect(noop.generation).toBe(2);
   }, 120_000);
});
