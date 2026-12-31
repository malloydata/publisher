// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A whole server's start: its store opens, every version of it is held before it is
 * ready, and the environments answer from what is held.
 */

import { afterAll, beforeAll, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { parseEnvironmentName, parsePackageName } from "../core/identity";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { withModel } from "../package/load_package";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { EnvironmentStore } from "../server_root/environment_store";
import { VersionRecord } from "../compile/saves/version_record";
import { HeldVersions } from "./held_versions";
import { holdVersions } from "./server_versions";

let root: string;
let pool: PackageLoadPool;
let restore = () => {};
beforeAll(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "server-versions-"));
   const source = path.join(root, "sources", "sales");
   writePackageFiles(
      source,
      { "sales.malloy": `source: one is duckdb.sql("SELECT 1 AS answer")\n` },
      { manifest: { name: "sales", version: "1.0.0" } },
   );
   fs.mkdirSync(path.join(root, "server"));
   fs.writeFileSync(
      path.join(root, "server", "publisher.config.json"),
      JSON.stringify({
         environments: [
            {
               name: "Shop",
               packages: [{ name: "sales", location: source }],
               connections: [],
            },
         ],
      }),
   );
   restore = installSettings({ cwd: path.join(root, "server") }).restore;
   pool = new PackageLoadPool(1);
});
afterAll(async () => {
   await pool.shutdown();
   restore();
   fs.rmSync(root, { recursive: true, force: true });
});

const saves = () => path.join(root, "server", "publisher_data", ".compiled");
const filesOf = (dir: string) =>
   (fs.readdirSync(dir, { recursive: true }) as string[]).sort();

/** Opens the store as a boot does, says what it held, and closes it. */
async function boot() {
   const store = new EnvironmentStore(path.join(root, "server"));
   const alone = spyOn(pool, "jobsAfterReady");
   const versions = holdVersions(store, {
      pool,
      workers: 1,
      timeoutMs: 60_000,
   });
   void store.start();
   expect(alone).not.toHaveBeenCalled();
   await store.finishedInitialization;
   await new Promise((done) => setTimeout(done));
   // From now on the other cores are for queries.
   expect(alone).toHaveBeenCalledTimes(1);
   alone.mockRestore();
   const status = await store.getStatus();
   // Before any request names it.
   expect(status.environments?.[0]?.packages).toMatchObject([
      { name: "sales", versionId: "1.0.0", loaded: true },
   ]);
   expect(status.initError).toBeUndefined();
   const environment = await store.getEnvironment(
      parseEnvironmentName("Shop"),
      false,
   );
   const served = await environment.getPackage(
      parsePackageName("sales"),
      false,
   );
   const useModel = () => withModel(served, "sales.malloy", () => {});
   await useModel();
   // What the memory governor calls. The next request reads the model from its save.
   expect(versions.dropIdleModels().values).toBeGreaterThan(0);
   expect(versions.dropIdleModels().values).toBe(0);
   const makes = spyOn(pool, "makeSaves");
   await useModel();
   expect(makes).not.toHaveBeenCalled();
   makes.mockRestore();
   expect(versions.dropIdleModels().values).toBeGreaterThan(0);
   const held = environment.heldVersions();
   const contracts = await Promise.all(held.map((each) => each.contract()));
   const one = environment.heldVersion("sales", "1.0.0");
   const none = environment.heldVersion("sales", "2.0.0");
   versions.stop();
   for (const each of store.getLoadedEnvironments()) {
      await each.closeAllConnections();
   }
   await (
      store as unknown as { storageManager: { close(): Promise<void> } }
   ).storageManager.close();
   return { held, one, none, contracts };
}

it("captures nothing on a server whose start failed", async () => {
   const captures = spyOn(
      HeldVersions.prototype,
      "captureWaiting",
   ).mockResolvedValue();
   try {
      for (const initError of ["The store cannot be read.", null]) {
         let start: Parameters<EnvironmentStore["setStartWork"]>[0];
         const ends = Promise.withResolvers<void>();
         const { stop } = holdVersions(
            {
               finishedInitialization: ends.promise,
               getInitError: () => initError,
               serverRootPath: root,
               setStartWork: (work) => void (start = work),
               setVersionHolder: () => {},
               storageManager: {
                  getRepository: () => ({
                     listEnvironments: async () => [],
                     listVersionsByEnvironment: async () => [],
                     listInputObservations: async () => [],
                     putInputObservations: async () => {},
                  }),
               },
            },
            { pool, workers: 1, timeoutMs: 60_000 },
         );
         const loadVersions = await start!(new Map());
         await loadVersions(() => {});
         ends.resolve();
         await ends.promise;
         await new Promise((done) => setTimeout(done));
         stop();
         expect(captures).toHaveBeenCalledTimes(initError ? 0 : 1);
      }
   } finally {
      captures.mockRestore();
   }
});

it("holds every version before the server is ready, and finds what it saved at the next start", async () => {
   const first = await boot();
   expect(first.held.map(({ row }) => row.versionId)).toEqual(["1.0.0"]);
   expect(first.none).toBeUndefined();
   expect(first.contracts.map((each) => each?.inputs.length)).toEqual([1]);
   const { record, error, missing, loadedAt } = first.one!;
   if (!(record instanceof VersionRecord)) throw new Error("It has none.");
   expect({ error, missing }).toEqual({ error: undefined, missing: [] });
   expect(record.current.surfaceFiles().map((file) => file.path)).toEqual([
      "sales.malloy",
   ]);
   expect(loadedAt).toBeInstanceOf(Date);

   const files = filesOf(saves());
   expect(files.length).toBeGreaterThan(0);
   const times = files.map((f) => fs.statSync(path.join(saves(), f)).mtimeMs);
   const second = await boot();
   const again = second.one!.record as typeof record;
   expect(again.current.compiled!.key).toBe(record.current.compiled!.key);
   expect(filesOf(saves())).toEqual(files);
   expect(files.map((f) => fs.statSync(path.join(saves(), f)).mtimeMs)).toEqual(
      times,
   );
}, 60_000);

it("binds a version again when a connection is edited while the start loads it", async () => {
   const { holdFound } = HeldVersions.prototype;
   const rebind = spyOn(HeldVersions.prototype, "rebind");
   const holds = spyOn(HeldVersions.prototype, "holdFound").mockImplementation(
      function (this: HeldVersions, load) {
         return holdFound.call(this, async () => {
            const found = await load();
            for (const { environmentName } of found.started) {
               this.connectionsChanged(environmentName, new Set(["duckdb"]));
            }
            return found;
         }) as ReturnType<typeof load>;
      },
   );
   try {
      await boot();
      expect(rebind.mock.calls.map(([name]) => name.versionId)).toEqual([
         "1.0.0",
      ]);
   } finally {
      holds.mockRestore();
      rebind.mockRestore();
   }
}, 60_000);

it("names a version that the start stopped waiting for, until it is captured", async () => {
   const opened = async (makes: typeof pool.makeSaves, timeoutMs: number) => {
      const store = new EnvironmentStore(path.join(root, "server"));
      const versions = holdVersions(store, {
         pool: { makeSaves: makes, jobsAfterReady: () => {} },
         workers: 1,
         timeoutMs,
      });
      void store.start();
      await store.finishedInitialization;
      const close = async () => {
         versions.stop();
         for (const each of store.getLoadedEnvironments()) {
            await each.closeAllConnections();
         }
         await (
            store as unknown as { storageManager: { close(): Promise<void> } }
         ).storageManager.close();
      };
      const name = parseEnvironmentName("Shop");
      return { store, close, shop: await store.getEnvironment(name, false) };
   };
   const make: typeof pool.makeSaves = (request) => pool.makeSaves(request);
   const before = await opened(make, 60_000);
   const { contracts, versions } = before.shop.atStart();
   const [row] = await versions();
   await contracts!.deleteVersionContract!(
      row!.environmentId,
      "sales",
      "1.0.0",
   );
   await before.close();

   const { promise: answers, resolve: answer } = Promise.withResolvers<void>();
   const { store, close } = await opened(async (request) => {
      await answers;
      return make(request);
   }, 20);
   try {
      const { loadErrors } = await store.getStatus();
      const named = loadErrors!.find(({ versionId }) => versionId === "1.0.0");
      expect(named).toMatchObject({ package: "sales", transient: true });
      expect(named!.message).toContain("tried again now that the server");
      answer();
      const until = Date.now() + 30_000;
      let status = await store.getStatus();
      while (status.loadErrors && Date.now() < until) {
         await Bun.sleep(20);
         status = await store.getStatus();
      }
      expect(status.loadErrors).toBeUndefined();
      expect(status.environments?.[0]?.packages).toMatchObject([
         { versionId: "1.0.0", loaded: true },
      ]);
   } finally {
      answer();
      await close();
   }
}, 60_000);
