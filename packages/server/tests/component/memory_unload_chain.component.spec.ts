// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Memory pressure over versions that the server holds, end to end: a release
 * pass stops the idle load workers, flushes and squeezes, and unloads no
 * version, however long the pressure lasts, since a held version has no model
 * of its own in memory. Each answers as before. The governor, the release pass
 * and the store are wired as the composition root wires them (main_server.ts),
 * with RSS and every clock injected, so nothing sleeps.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { collectGarbage } from "../../src/heap_used";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import {
   flushDuckDBAllocator,
   openSqueezeTargets,
   releaseDuckDBMemory,
} from "../../src/service/duckdb/duckdb_memory_release";
import type { Environment } from "../../src/service/environment/environment";
import { EnvironmentStore } from "../../src/service/server_root/environment_store";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../../src/service/core/identity";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { withModel } from "../../src/service/package/load_package";
import type { Package } from "../../src/service/package/package";
import { getPackageLoadPool } from "../../src/service/package/load/package_load_pool";
import { PackageMemoryGovernor } from "../../src/service/package/package_memory_governor";
import type { VersionService } from "../../src/service/versions/version_service";
import { installSettings } from "../../src/test_helpers/settings_env";
import { startedStore } from "../../src/test_helpers/started_store";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const MODEL = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;
const MAX = 1_000_000_000;
const HIGH_RSS = 0.95 * MAX;
const LOW_RSS = 0.1 * MAX;

let root: string | undefined;
let store: EnvironmentStore | undefined;
let governor: PackageMemoryGovernor | undefined;
let restoreSettings: (() => void) | undefined;

async function closeStore(): Promise<void> {
   if (!store) return;
   for (const environment of store.getLoadedEnvironments()) {
      await environment.closeAllConnections();
   }
   await (
      store as unknown as { storageManager: { close(): Promise<void> } }
   ).storageManager.close();
   store = undefined;
}

afterEach(async () => {
   governor?.stop();
   governor = undefined;
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   if (root) fs.rmSync(root, { recursive: true, force: true });
   root = undefined;
});

function source(name: string, version: string): string {
   const dir = path.join(root!, "sources", `${name}-${version}`);
   writePackageFiles(
      dir,
      { "model.malloy": MODEL },
      { manifest: { name, description: `${name} package`, version } },
   );
   return dir;
}

function org(): Promise<Environment> {
   return store!.getEnvironment(parseEnvironmentName("org"), false);
}

function versionsOf(environment: Environment): VersionService<Package> {
   return environment.getVersionService() as VersionService<Package>;
}

async function boot(): Promise<void> {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "memory-unload-chain-")),
   );
   const serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: "org",
               packages: [
                  { name: "anchor", location: source("anchor", "1.0.0") },
               ],
               connections: [],
            },
         ],
      }),
   );
   restoreSettings = installSettings({ env: {}, cwd: serverRoot }).restore;
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
}

async function restart(): Promise<void> {
   await closeStore();
   store = startedStore(new EnvironmentStore(path.join(root!, "server")));
   await store.finishedInitialization;
}

async function publish(version: string): Promise<void> {
   const dir = source("sales", version);
   await versionsOf(await org()).publish(
      "sales",
      (staging) => fs.promises.cp(dir, staging, { recursive: true }),
      { sourceLocation: dir, promotion: "on-publish" },
   );
}

/** Run a query on one version of `sales`, loading it if it is not. */
async function answer(versionId: string): Promise<unknown[]> {
   const pkg = await (
      await org()
   ).getPackage(parsePackageName("sales"), false, {
      versionId: VersionRef.parse(versionId),
   });
   const res = await withModel(pkg, "model.malloy", (model) =>
      model!.runQuery(
         unrecordedAudit(),
         { query: "run: numbers -> { select: answer }" },
         QueryPrivileges.of({ bypassFilters: true }),
      ),
   );
   return res.compactResult as unknown as unknown[];
}

/** The `/status` entry of one version of `sales`. */
async function entryOf(
   versionId: string,
): Promise<Record<string, unknown> | undefined> {
   const status = await store!.getStatus({ includeLoading: false });
   return status.environments[0].packages?.find(
      (p) => p.name === "sales" && p.versionId === versionId,
   ) as Record<string, unknown> | undefined;
}

describe("memory pressure over versions that the server holds", () => {
   it("stops the idle workers, and unloads no version", async () => {
      await boot();
      for (const v of ["1.0.0", "2.0.0", "3.0.0"]) await publish(v);
      await restart();
      const environment = await org();
      const versions = versionsOf(environment);

      const answersAll = async () => {
         for (const v of ["1.0.0", "2.0.0", "3.0.0"]) {
            expect(await answer(v)).toEqual([{ answer: 1 }]);
            expect(await entryOf(v)).toMatchObject({ loaded: true });
         }
      };
      await answersAll();
      const copies = ["1.0.0", "2.0.0", "3.0.0"].map((v) =>
         versions.cache.peek("sales", v),
      );

      let clock = 1_700_000_000_000;
      const now = () => clock;
      let rss = HIGH_RSS;
      governor = new PackageMemoryGovernor(
         {
            maxMemoryBytes: MAX,
            highWaterFraction: 0.9,
            lowWaterFraction: 0.5,
            checkIntervalMs: 60_000,
            backpressureEnabled: true,
            stuckReadinessAfterMs: 0,
            stuckExitAfterMs: 0,
         },
         () => rss,
         { heapUsedSampler: () => 0, now },
      );
      store!.setMemoryGovernor(governor);
      let passes = 0;
      // As main_server.ts wires it, on the fake clock.
      governor.setReleaser(async () => {
         passes++;
         await releaseDuckDBMemory({
            dropIdleModels: () => ({ values: 0, bytes: 0 }),
            collectGarbage,
            stopIdleLoadWorkers: () => getPackageLoadPool().stopIdleWorkers(),
            flush: flushDuckDBAllocator,
            squeezeTargets: openSqueezeTargets,
         });
      }, now);

      expect(getPackageLoadPool().size).toBeGreaterThan(0);
      governor.tick();
      expect(governor.isBackpressured()).toBe(true);
      await governor.whenReleased();
      // The first pass stops the load workers, which have no job.
      expect(getPackageLoadPool().size).toBe(0);

      // An hour of pressure, with no version asked for.
      for (; passes < 5; clock += 60 * 60_000) {
         governor.tick();
         await governor.whenReleased();
      }
      rss = LOW_RSS;
      governor.tick();
      expect(governor.isBackpressured()).toBe(false);
      expect(
         ["1.0.0", "2.0.0", "3.0.0"].map((v) =>
            versions.cache.peek("sales", v),
         ),
      ).toEqual(copies);
      await answersAll();
   });
});
