// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { EnvironmentStore } from "./environment_store";
import { PackageRepository } from "../../storage/duckdb/PackageRepository";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";

/**
 * A store that lost rows (#2345), at the environment store: the boot is
 * refused (0.27.0), with a message naming the folders and the fix, and no
 * folder is touched. A boot with nothing lost, and a boot under
 * `--initialize-storage` (the way to discard the folders), are not.
 */

const ENV = "env1";
const MODEL = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

afterEach(async () => {
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   if (root) fs.rmSync(root, { recursive: true, force: true });
});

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

function writeConfig(serverRoot: string, packages: string[]): void {
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: packages.map((name) => {
                  const location = path.join(root, "sources", name);
                  fs.rmSync(location, { recursive: true, force: true });
                  writePackageFiles(
                     location,
                     { "model.malloy": MODEL },
                     { manifest: { name, version: "1.0.0" } },
                  );
                  return { name, location };
               }),
               connections: [],
            },
         ],
      }),
   );
}

async function start(serverRoot: string): Promise<EnvironmentStore> {
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
   return store;
}

/**
 * A server whose store holds environment `env1` and package `kept`, and whose
 * `env1/lost/` holds two version folders with no row: a lost WAL's trace.
 * The second boot restores from the store, with `lost` also in the config.
 */
async function bootAfterLoss(
   secondBootArgv: string[] = [],
): Promise<EnvironmentStore> {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "env-store-rows-missing-")),
   );
   const serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   writeConfig(serverRoot, ["kept"]);
   restoreSettings = installSettings({ cwd: serverRoot }).restore;
   await start(serverRoot);
   await closeStore();

   for (const version of ["1.0.0", "1.1.0"]) {
      writePackageFiles(
         path.join(serverRoot, "publisher_data", ENV, "lost", version),
         { "model.malloy": MODEL },
         { manifest: { name: "lost", version } },
      );
   }
   writeConfig(serverRoot, ["kept", "lost"]);
   restoreSettings();
   restoreSettings = installSettings({
      cwd: serverRoot,
      argv: secondBootArgv,
   }).restore;
   return start(serverRoot);
}

const lostDir = () => path.join(root, "server", "publisher_data", ENV, "lost");

describe("a store that lost rows, at the environment store (#2345)", () => {
   it("refuses the boot, naming the folders and the fix, and keeps them", async () => {
      const s = await bootAfterLoss();
      const refusal = s.storeRowsMissing;
      expect(refusal?.code).toBe("store_rows_missing");
      expect(refusal?.packages).toEqual([`${ENV}/lost`]);
      const status = await s.getStatus();
      expect(status.initialized).toBe(false);
      expect(status.initError).toContain("publisher_data/env1/lost");
      expect(status.initError).toContain("startup is refused");
      // Each way out is named.
      expect(status.initError).toContain("publisher.db.wal");
      expect(status.initError).toContain("move those folders out");
      expect(status.initError).toContain("--initialize-storage");
      // Not restored: the crash cleanup never ran over the lost folders.
      expect(s.getLoadedEnvironments()).toEqual([]);
      expect(fs.readdirSync(lostDir()).sort()).toEqual(["1.0.0", "1.1.0"]);
   }, 60_000);

   it("boots a store that lost nothing", async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "env-store-rows-missing-")),
      );
      const serverRoot = path.join(root, "server");
      fs.mkdirSync(serverRoot);
      writeConfig(serverRoot, ["kept"]);
      restoreSettings = installSettings({ cwd: serverRoot }).restore;
      await start(serverRoot);
      await closeStore();
      const s = await start(serverRoot);
      expect(s.storeRowsMissing).toBeUndefined();
      const status = await s.getStatus();
      expect(status.initError).toBeUndefined();
      expect(status.initialized).toBe(true);
   }, 60_000);

   it("boots under --initialize-storage, which discards the folders", async () => {
      const s = await bootAfterLoss(["--initialize-storage"]);
      expect(s.storeRowsMissing).toBeUndefined();
      expect((await s.getStatus()).initError).toBeUndefined();
      expect(fs.existsSync(path.join(lostDir(), "1.1.0"))).toBe(false);
   }, 60_000);

   it("keeps the folders when the check cannot read the store, and boots", async () => {
      // The check's first read of the store's packages fails; the restore's
      // own reads after it succeed. The case-variant check (SD-A6), which
      // reads them before, is let through: it is not the check under test.
      const real = PackageRepository.prototype.listPackages;
      let failed = false;
      const read = spyOn(
         PackageRepository.prototype,
         "listPackages",
      ).mockImplementation(function (
         this: PackageRepository,
         ...args: Parameters<typeof real>
      ) {
         const caseCheck = new Error().stack?.includes(
            "refuseCaseVariantStorePackages",
         );
         if (!failed && !caseCheck) {
            failed = true;
            return Promise.reject(new Error("the store did not answer"));
         }
         return real.apply(this, args);
      });
      try {
         const s = await bootAfterLoss();
         expect(failed).toBe(true);
         expect(s.storeRowsMissing).toBeUndefined();
         expect((await s.getStatus()).initialized).toBe(true);
         // The crash cleanup would have removed them: no row names them.
         expect(fs.readdirSync(lostDir()).sort()).toEqual(["1.0.0", "1.1.0"]);
      } finally {
         read.mockRestore();
      }
   }, 60_000);

   it("refuses an emptied store whose configured package's folder holds versions the API published", async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "env-store-rows-missing-")),
      );
      const serverRoot = path.join(root, "server");
      fs.mkdirSync(serverRoot);
      writeConfig(serverRoot, ["sales"]);
      restoreSettings = installSettings({ cwd: serverRoot }).restore;
      const s = await start(serverRoot);
      // A second version, published through the API beside the config's.
      const extra = path.join(root, "sources", "sales-2");
      writePackageFiles(
         extra,
         { "model.malloy": MODEL },
         { manifest: { name: "sales", version: "2.0.0" } },
      );
      const environment = s
         .getLoadedEnvironments()
         .find((e) => e.getEnvironmentName() === ENV)!;
      await environment.getVersionService()!.publish(
         "sales",
         async (stagingPath) => {
            await fs.promises.cp(extra, stagingPath, { recursive: true });
         },
         { sourceLocation: extra, promotion: "on-publish" },
      );
      await closeStore();
      // The store is gone, its log with it; the folders are not.
      for (const file of ["publisher.db", "publisher.db.wal"]) {
         fs.rmSync(path.join(serverRoot, file), { force: true });
      }
      const salesDir = path.join(serverRoot, "publisher_data", ENV, "sales");
      expect(fs.readdirSync(salesDir).sort()).toEqual(["1.0.0", "2.0.0"]);

      const again = await start(serverRoot);
      expect(again.storeRowsMissing?.packages).toEqual([`${ENV}/sales`]);
      // Not taken over by the config's publish of 1.0.0.
      expect(fs.readdirSync(salesDir).sort()).toEqual(["1.0.0", "2.0.0"]);
   }, 60_000);
});
