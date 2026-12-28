// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Repro for #2831: a run DELETE is record-only (it never drops the table),
 * yet it drops the only record of the generation the run wrote, so the next
 * standalone run mints that number again while the warehouse table still
 * carries the deleted run's build stamp. The first two cases fail before
 * the fix; the next two prove each half alone (the generation marks with the
 * table dropped, the table's stamp with the marks emptied), and the next
 * that a table moved to the build late has its stamp read too. The last (an
 * incremental table over an incremental parent whose build was deleted and
 * re-minted) is a guard that passes either way: the record of what the
 * downstream read and the record of the parent's build are in one manifest,
 * so a delete forgets both.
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
import type { ManifestEntry } from "../domain/types";
import { MaterializationService } from "./materialization_service";
import { readBuildStamp } from "./table_ownership";
import { databaseTableSite } from "./table_site";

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

#(materialize) name="sg_up" refresh="incremental" watermark="d"
source: up is ev

#(materialize) name="sg_down" refresh="incremental" watermark="d"
source: down is up extend { dimension: big is amt > 150 }

#(materialize) name="sg_base"
source: base is ev extend { where: amt > 0 }

#(materialize) name="sg_reader"
source: reader is base extend { dimension: twice is amt * 2 }
`;

describe("#2831: a standalone run's generation after its newest run is deleted", () => {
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

   /** The build stamp the warehouse table carries (table_mark_sql.ts). */
   async function stampOf(table: string) {
      const warehouse = await env.getMalloyConnection("warehouse");
      return readBuildStamp(databaseTableSite(warehouse as never), table);
   }

   function entryOf(run: Materialization, source: string): ManifestEntry {
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const entry = Object.values(run.manifest?.entries ?? {}).find(
         (e) => e.sourceName === source,
      );
      expect(entry).toBeDefined();
      return entry!;
   }

   it("never mints a deleted run's generation again", async () => {
      expect(entryOf(await standalone("ev_full"), "ev_full").generation).toBe(
         1,
      );
      const second = await standalone("ev_full", { forceRefresh: true });
      expect(entryOf(second, "ev_full").generation).toBe(2);
      // The table still holds generation 2's build after the delete.
      await service.deleteMaterialization(ENV, "pa", second.id);
      expect(await stampOf("sg_full")).toEqual(
         expect.objectContaining({ generation: 2 }),
      );

      const next = entryOf(
         await standalone("ev_full", { forceRefresh: true }),
         "ev_full",
      );
      // origin/main: 2, the deleted run's number, minted again.
      expect(next.generation).toBe(3);
   }, 120_000);

   it("never mints below the build its table is stamped with after two deletes", async () => {
      expect(entryOf(await standalone("ev_full"), "ev_full").generation).toBe(
         1,
      );
      const second = await standalone("ev_full", { forceRefresh: true });
      const third = await standalone("ev_full", { forceRefresh: true });
      expect(entryOf(third, "ev_full").generation).toBe(3);
      await service.deleteMaterialization(ENV, "pa", third.id);
      await service.deleteMaterialization(ENV, "pa", second.id);
      expect(await stampOf("sg_full")).toEqual(
         expect.objectContaining({ generation: 3 }),
      );

      const next = entryOf(
         await standalone("ev_full", { forceRefresh: true }),
         "ev_full",
      );
      // origin/main: 2, older than the generation the table was stamped
      // with, which the 0.31.0 unconditional fence (#2891) would refuse.
      expect(next.generation).toBe(4);
   }, 120_000);

   it("mints past a deleted run's generation from the marks alone, its table dropped", async () => {
      await standalone("ev_full");
      const second = await standalone("ev_full", { forceRefresh: true });
      expect(entryOf(second, "ev_full").generation).toBe(2);
      await service.deleteMaterialization(ENV, "pa", second.id);
      // No stamp to read: only the generation mark remembers 2.
      const warehouse = await env.getMalloyConnection("warehouse");
      await warehouse.runSQL("DROP TABLE sg_full");
      expect(await repo.listStoredGenerationMarks(ENV_ID, "pa")).toContainEqual(
         { address: entryOf(second, "ev_full").sourceEntityId, generation: 2 },
      );

      const next = entryOf(
         await standalone("ev_full", { forceRefresh: true }),
         "ev_full",
      );
      expect(next.generation).toBe(3);
   }, 120_000);

   it("mints past the table's stamp alone, its marks lost (a store rolled back, or restored)", async () => {
      await standalone("ev_full");
      const second = await standalone("ev_full", { forceRefresh: true });
      const third = await standalone("ev_full", { forceRefresh: true });
      await service.deleteMaterialization(ENV, "pa", third.id);
      await service.deleteMaterialization(ENV, "pa", second.id);
      await db.run("DELETE FROM stored_generation_marks");
      expect(await stampOf("sg_full")).toEqual(
         expect.objectContaining({ generation: 3 }),
      );

      const next = entryOf(
         await standalone("ev_full", { forceRefresh: true }),
         "ev_full",
      );
      expect(next.generation).toBe(4);
   }, 120_000);

   it("mints past the stamp of a carried table its upstream's rebuild moves back to the build", async () => {
      await standalone("reader");
      const second = await standalone("reader", { forceRefresh: true });
      const third = await standalone("reader", { forceRefresh: true });
      expect(entryOf(third, "reader").generation).toBe(3);
      await service.deleteMaterialization(ENV, "pa", third.id);
      await service.deleteMaterialization(ENV, "pa", second.id);
      // As a store written by a release without marks.
      await db.run("DELETE FROM stored_generation_marks");
      expect(await stampOf("sg_reader")).toEqual(
         expect.objectContaining({ generation: 3 }),
      );
      // The run derives both as carried. The upstream has lost its mark, so
      // the ownership check, after that, moves it and its reader to the build.
      const warehouse = await env.getMalloyConnection("warehouse");
      await warehouse.runSQL("COMMENT ON TABLE sg_base IS NULL");

      const next = await standalone("reader");
      expect(entryOf(next, "reader").generation).toBe(4);
      expect(await stampOf("sg_reader")).toEqual(
         expect.objectContaining({ generation: 4 }),
      );
   }, 120_000);

   it("an incremental table over a parent whose deleted build was re-minted holds the parent's rows", async () => {
      const warehouse = await env.getMalloyConnection("warehouse");
      const rows = async (table: string) =>
         (
            await warehouse.runSQL(
               `SELECT strftime(d, '%Y-%m-%d') AS d, amt FROM ${table} ORDER BY d`,
            )
         ).rows;
      // Both tables seeded at generation 1; the downstream reads parent g1.
      const first = await standalone("down");
      expect(entryOf(first, "down").generation).toBe(1);
      // Both rebuilt in full: generation 2, the downstream reading parent g2.
      const second = await standalone("down", { reseed: true });
      expect(entryOf(second, "up").generation).toBe(2);
      // Record-only delete: both tables still hold generation 2's build.
      await service.deleteMaterialization(ENV, "pa", second.id);
      // A row below both watermarks restated, then the parent rebuilt in
      // full alone, at a number its deleted build held before the fix.
      await warehouse.runSQL(
         "UPDATE ev SET amt = 999 WHERE d = DATE '2026-01-01'",
      );
      await standalone("up", { reseed: true });
      // The downstream must not extend by delta past the restated row.
      const third = await standalone("down");
      expect(third.status).toBe("MANIFEST_FILE_READY");
      expect(await rows("sg_down")).toEqual(await rows("ev"));
      expect(await rows("sg_up")).toEqual(await rows("ev"));
   }, 120_000);
});
