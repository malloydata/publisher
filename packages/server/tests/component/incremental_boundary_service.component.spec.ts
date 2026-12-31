// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a run of the whole service reads an incremental source's boundary
 * from, with no per-process ledger (delta planner D2), end to end on DuckDB:
 *
 * - A standalone run reads it from the newest committed entry for the table,
 *   through supersession, never from the manifest the package binds: once a
 *   newer committed run recorded the table under another source, the
 *   binding still names the old entry, and the run seeds rather than deltas
 *   from it.
 * - A run that swapped a full rebuild in and then stopped before its manifest
 *   committed records the rebuild first, so the next run seeds rather than
 *   deltas from the older boundary over rows it does not describe.
 * - A host's run that echoes no `buildInstructions.ledger` reads it from the
 *   manifest the package binds, and deltas.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { writeRecordsIn } from "../../src/service/materialization/domain/serving_line";
import { splitManifestEntries } from "../../src/service/materialization/run/manifest_loader";
import { bindTables } from "../../src/test_helpers/spec_environment";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

const MODEL = `##! experimental.persistence
source: ev is duckdb.table('ev')

#(materialize) name="events" refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt }
`;

type Row = Record<string, unknown>;
type Entry = {
   sourceName: string;
   physicalTableName: string;
   refresh?: string;
   lateRows?: { count: number };
   schema?: { name: string; type: string }[];
   dataAsOf?: string;
};

describe("an incremental source's boundary, read by the run service", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   async function sql(text: string): Promise<Row[]> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const connection = await pkg.getMalloyConnection("duckdb");
      return (await connection.runSQL(text)).rows as Row[];
   }

   async function build(
      options: Record<string, unknown> = {},
   ): Promise<Materialization> {
      const created = await service.createMaterialization(
         ENV,
         PKG,
         options as never,
      );
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            const settled = (await repo.getMaterializationById(created.id))!;
            expect([settled.status, settled.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            return settled;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const entryOf = (m: Materialization): Entry & Record<string, unknown> =>
      Object.values(
         (m.manifest as { entries: Record<string, Entry> }).entries,
      ).find((e) => e.sourceName === "events")!;

   /** Bind `run`'s manifest to the package, as a host does. */
   async function hostBinds(run: Materialization): Promise<void> {
      const manifestLocation = path.join(root, `manifest-${run.id}.json`);
      fs.writeFileSync(manifestLocation, JSON.stringify(run.manifest));
      await env.updatePackage(PKG, { name: PKG, manifestLocation });
   }

   /** Bind the tables of `run`'s manifest, and nothing later. */
   async function bindManifestOf(run: Materialization): Promise<void> {
      await bindTables(
         await env.getPackage(parsePackageName(PKG), false),
         splitManifestEntries(
            (run.manifest as { entries: Record<string, never> }).entries,
            "the run's manifest",
         ).tableNameManifest,
      );
   }

   /**
    * A reseed whose rebuild swaps in, and whose commit then fails: what a run
    * killed between its swap and its manifest leaves.
    */
   async function reseedKilledAfterSwap(): Promise<Materialization> {
      const committer = (
         service as unknown as {
            committer: { commit: (...args: unknown[]) => Promise<unknown> };
         }
      ).committer;
      const commit = committer.commit.bind(committer);
      committer.commit = async () => {
         throw new Error("killed after the swap (test)");
      };
      const killed = await service.createMaterialization(ENV, PKG, {
         reseed: true,
      } as never);
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(killed.id);
         if (m && ["FAILED", "CANCELLED"].includes(m.status)) break;
         if (m?.status === "MANIFEST_FILE_READY") {
            throw new Error("the rebuild was not stopped before its commit");
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      while (running.has(killed.id)) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      committer.commit = commit;
      return (await repo.getMaterializationById(killed.id))!;
   }

   /** Let the next run's clock pass a whole-second boundary. */
   const tick = () => new Promise((resolve) => setTimeout(resolve, 1100));

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("incr-duckdb-", {
         id: ENV_ID,
         name: ENV,
      }));
      // The package's own DuckDB holds the source table, so the package
      // loads first with a model that reads none, then with the real one.
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": `source: none is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      await sql(`CREATE TABLE ev AS SELECT * FROM (VALUES
        (1, date_trunc('second', LOCALTIMESTAMP - INTERVAL 3 HOUR)::TIMESTAMP, 10.0::DOUBLE),
        (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 2 HOUR)::TIMESTAMP, 20.0)
      ) AS t(id, loaded_at, amt)`);
      fs.writeFileSync(path.join(envPath, PKG, "m.malloy"), MODEL);
      await env.getPackage(parsePackageName(PKG), true);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore();
      await __setPackageLoadPoolForTests(null);
   });

   it("standalone: seeds once a newer committed run recorded its table, though the binding still names its entry", async () => {
      const seed = await build();
      const events = entryOf(seed);
      expect(events.refresh).toBe("full");
      // The package binds the seed's manifest (a configured
      // manifestLocation), so the binding names the seed's entry.
      await bindManifestOf(seed);
      // A newer committed run records the same table for another source
      // (as another version's rebuild under other SQL does), with no
      // boundary of its own. The package still binds the seed's manifest.
      const other = await repo.createMaterialization(ENV_ID, PKG, "PENDING");
      await repo.updateMaterialization(other.id, {
         status: "MANIFEST_FILE_READY",
         completedAt: new Date(Date.now() + 1000),
         manifest: {
            entries: {
               "other-version": {
                  sourceEntityId: "other-version",
                  sourceName: "events_other",
                  physicalTableName: events.physicalTableName,
                  connectionName: "duckdb",
               },
            },
         } as never,
      });
      await sql(
         `INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 300.0)`,
      );
      await tick();
      const next = await build();
      expect(entryOf(next).refresh).toBe("full");
   });

   it("standalone: seeds after a rebuild that swapped in and then failed to commit, never deltas from the older boundary", async () => {
      await build();
      // A merge seed over a key repeated in the source: what the swap puts
      // under the served name, no committed boundary describes.
      await sql(
         `INSERT INTO ev VALUES (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 2 HOUR)::TIMESTAMP, 20.0)`,
      );
      const killed = await reseedKilledAfterSwap();
      expect(
         writeRecordsIn(killed.metadata ?? null)
            .filter((r) => r.rebuilt)
            .map((r) => [r.physicalTableName, typeof r.generation]),
      ).toEqual([["events", "number"]]);
      await sql(
         `DELETE FROM ev WHERE id = 2 AND amt = 20.0 AND rowid = (SELECT max(rowid) FROM ev WHERE id = 2)`,
      );
      await sql(
         `INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 300.0)`,
      );
      await tick();
      const next = await build();
      expect(entryOf(next).refresh).toBe("full");
      // The generation the killed run swapped in is never minted again.
      const swapped = writeRecordsIn(killed.metadata ?? null).find(
         (r) => r.rebuilt,
      )!.generation!;
      expect(entryOf(next).generation).toBeGreaterThan(swapped);
      // The reseed's own commit settles it: the failed run's record
      // forces no further seed.
      await sql(
         `INSERT INTO ev VALUES (4, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 MINUTE)::TIMESTAMP, 400.0)`,
      );
      await tick();
      expect(entryOf(await build()).refresh).toBe("delta");
   });

   it("host: seeds, echoing no ledger, after a rebuild here swapped in and failed to commit, though the bound manifest records the older boundary", async () => {
      const seed = await build();
      const events = entryOf(seed);
      await bindManifestOf(seed);
      await reseedKilledAfterSwap();
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const plan = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (s) => s.name === "events",
      )!;
      await sql(
         `INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 300.0)`,
      );
      await tick();
      const run = await build({
         buildInstructions: [
            {
               sourceEntityId: plan.sourceEntityId,
               sourceID: plan.sourceID,
               materializedTableId: "mt-events",
               physicalTableName: events.physicalTableName,
               // A build after the seed's (generation 1, which the
               // standalone run minted): the same one again is a re-send.
               generation: 2,
               realization: "COPY",
            },
         ],
      });
      expect(entryOf(run).refresh).toBe("full");
   });

   it("host: deltas from the bound manifest when the caller echoes no ledger", async () => {
      const seed = await build();
      const events = entryOf(seed);
      // The host binds the seed's manifest, as Credible does.
      await hostBinds(seed);
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const plan = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (s) => s.name === "events",
      )!;
      await sql(
         `INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 300.0)`,
      );
      await tick();
      const run = await build({
         buildInstructions: [
            {
               sourceEntityId: plan.sourceEntityId,
               sourceID: plan.sourceID,
               materializedTableId: "mt-events",
               physicalTableName: events.physicalTableName,
               // A build after the seed's (generation 1, which the
               // standalone run minted): the same one again is a re-send.
               generation: 2,
               realization: "COPY",
            },
         ],
      });
      expect(entryOf(run).refresh).toBe("delta");
   });
});
