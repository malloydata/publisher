// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Memory pressure gives a package version back, end to end: back-pressure
 * that lasts {@link SUSTAINED_PRESSURE_MS} lets a release pass unload the
 * least recently used idle version that is not its package's `latest`;
 * `/status` then reports it `loaded: false, archived: false`, and the next
 * query to it loads it again and answers. The governor, the release pass and
 * the store are wired as the composition root wires them (main_server.ts),
 * with RSS and every clock injected, so nothing sleeps.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import {
   flushDuckDBAllocator,
   openSqueezeTargets,
   releaseDuckDBMemory,
   UNLOAD_IDLE_MS,
} from "../../src/service/duckdb/duckdb_memory_release";
import type { Environment } from "../../src/service/environment/environment";
import { EnvironmentStore } from "../../src/service/server_root/environment_store";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../../src/service/core/identity";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import { getPackageLoadPool } from "../../src/service/package/load/package_load_pool";
import {
   PackageMemoryGovernor,
   RELEASE_INTERVAL_MS,
   SUSTAINED_PRESSURE_MS,
} from "../../src/service/package/package_memory_governor";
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
   const res = await pkg
      .getModel("model.malloy")!
      .runQuery(
         unrecordedAudit(),
         { query: "run: numbers -> { select: answer }" },
         QueryPrivileges.of({ bypassFilters: true }),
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

describe("memory pressure unloads an idle version, and the next query loads it", () => {
   it("unloads the least recently used idle non-latest copy, reports it, and serves it again", async () => {
      await boot();
      for (const v of ["1.0.0", "2.0.0", "3.0.0"]) await publish(v);
      // A restart loads only `latest`; the queries below load the others.
      await restart();
      const environment = await org();
      const versions = versionsOf(environment);

      // One fake clock for the cache's last-used stamps, the governor's
      // release timing and the idle rule.
      let clock = 1_700_000_000_000;
      const now = () => clock;
      (versions.cache as unknown as { now: () => number }).now = now;

      // `latest` (3.0.0) is served first, so it is the least recently used of
      // all: only the `latest` rule keeps it. 2.0.0 is served after 1.0.0, and
      // both are idle at the unload, so only the LRU order picks 1.0.0.
      async function serveFrom(base: number): Promise<void> {
         clock = base;
         expect(await answer("3.0.0")).toEqual([{ answer: 1 }]);
         clock = base + 1_000;
         expect(await answer("1.0.0")).toEqual([{ answer: 1 }]);
         clock = base + 30_000;
         expect(await answer("2.0.0")).toEqual([{ answer: 1 }]);
      }
      await serveFrom(clock);
      for (const v of ["1.0.0", "2.0.0", "3.0.0"]) {
         expect(await entryOf(v)).toMatchObject({ loaded: true });
      }

      // RSS stays high until a version is unloaded.
      const unloads: string[] = [];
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
      const environmentStore = store!;
      // As main_server.ts wires it, on the fake clock.
      governor.setReleaser(
         ({ unload }) =>
            releaseDuckDBMemory(
               {
                  stopIdleLoadWorkers: () =>
                     getPackageLoadPool().stopIdleWorkers(),
                  flush: flushDuckDBAllocator,
                  squeezeTargets: openSqueezeTargets,
                  unloadCandidates: () =>
                     environmentStore.versionUnloadCandidates(),
                  unload: (candidate) => {
                     environmentStore.unloadVersionForMemory(candidate);
                     unloads.push(candidate.versionId);
                     rss = LOW_RSS;
                  },
                  now,
               },
               { unload },
            ),
         now,
      );

      // A short episode once every copy is idle: until back-pressure has
      // lasted SUSTAINED_PRESSURE_MS a pass flushes and squeezes, and
      // unloads nothing. Then it clears.
      clock += UNLOAD_IDLE_MS;
      expect(getPackageLoadPool().size).toBeGreaterThan(0);
      governor.tick();
      expect(governor.isBackpressured()).toBe(true);
      await governor.whenReleased();
      expect(unloads).toEqual([]);
      // The first pass stops the load workers, which have no job.
      expect(getPackageLoadPool().size).toBe(0);
      rss = LOW_RSS;
      governor.tick();
      expect(governor.isBackpressured()).toBe(false);
      rss = HIGH_RSS;

      // Every copy served again, and a second episode right after.
      const t0 = clock + RELEASE_INTERVAL_MS;
      await serveFrom(t0);
      const activatedAt = t0 + 31_000;
      clock = activatedAt;
      governor.tick();
      expect(governor.isBackpressured()).toBe(true);
      await governor.whenReleased();
      // Not sustained yet: the passes flush and squeeze, and unload nothing.
      expect(unloads).toEqual([]);
      clock = activatedAt + RELEASE_INTERVAL_MS;
      governor.tick();
      await governor.whenReleased();
      expect(unloads).toEqual([]);

      // Sustained, but no copy has gone unserved for UNLOAD_IDLE_MS: the
      // idle rule unloads nothing, and back-pressure holds.
      clock = activatedAt + SUSTAINED_PRESSURE_MS;
      expect(clock - (t0 + 1_000)).toBeLessThan(UNLOAD_IDLE_MS);
      governor.tick();
      await governor.whenReleased();
      expect(unloads).toEqual([]);
      governor.tick();
      expect(governor.isBackpressured()).toBe(true);

      // Still sustained, and now both non-`latest` copies are idle: the next
      // pass unloads exactly the least recently used of them.
      clock = t0 + 30_000 + UNLOAD_IDLE_MS;
      governor.tick();
      await governor.whenReleased();
      expect(unloads).toEqual(["1.0.0"]);

      // The fresh sample after the unload clears back-pressure.
      governor.tick();
      expect(governor.isBackpressured()).toBe(false);

      // (a) /status: unloaded, still published, and loadable on demand.
      const unloaded = await entryOf("1.0.0");
      expect(unloaded).toMatchObject({
         loaded: false,
         archived: false,
         notLoadedReason: "memory_unloaded",
      });
      expect(await entryOf("2.0.0")).toMatchObject({ loaded: true });
      expect(versions.cache.isLoaded("sales", "1.0.0")).toBe(false);
      expect(versions.cache.isLoaded("sales", "2.0.0")).toBe(true);

      // (b) The next query to it loads it again and answers, on a load worker
      // started for it.
      expect(getPackageLoadPool().size).toBe(0);
      expect(await answer("1.0.0")).toEqual([{ answer: 1 }]);
      expect(getPackageLoadPool().size).toBe(1);
      expect(await entryOf("1.0.0")).toMatchObject({ loaded: true });
      expect(await entryOf("1.0.0")).not.toHaveProperty("notLoadedReason");

      // (c) `latest` was never unloaded.
      expect(unloads).not.toContain("3.0.0");
      expect(await entryOf("3.0.0")).toMatchObject({ loaded: true });
      expect(versions.cache.isLoaded("sales", "3.0.0")).toBe(true);
   });
});
