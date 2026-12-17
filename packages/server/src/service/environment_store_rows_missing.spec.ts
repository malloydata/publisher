// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { EnvironmentStore } from "./environment_store";
import { parseEnvironmentName, parsePackageName } from "./identity";
import { installSettings } from "../test_helpers/settings_env";
import { startedStore } from "../test_helpers/started_store";
import { writePackageFiles } from "../test_helpers/temp_package";
import type { ResourceRepository } from "../storage/DatabaseInterface";

/**
 * A store that lost rows (#2345), as the environment store reports it: which
 * configured packages a boot exempts, and when a record is retired.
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

function repositoryOf(s: EnvironmentStore): ResourceRepository {
   return (
      s as unknown as {
         storageManager: { getRepository(): ResourceRepository };
      }
   ).storageManager.getRepository();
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

async function rowsMissing(s: EnvironmentStore): Promise<string[]> {
   const status = await s.getStatus();
   return (status.loadErrors ?? [])
      .filter((e) => e.codes?.includes("store-rows-missing"))
      .map((e) => `${e.environment}/${e.package}`);
}

/**
 * A server whose store holds environment `env1` and package `kept`, and whose
 * `env1/lost/` holds two version folders with no row: a lost WAL's trace.
 * The second boot restores from the store, with `lost` also in the config.
 */
async function bootAfterLoss(): Promise<EnvironmentStore> {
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
   return start(serverRoot);
}

describe("a store that lost rows, at the environment store (#2345)", () => {
   it("reports a configured package the restore does not register, and keeps its folders", async () => {
      const s = await bootAfterLoss();
      expect(await rowsMissing(s)).toEqual([`${ENV}/lost`]);
      expect(
         fs
            .readdirSync(
               path.join(root, "server", "publisher_data", ENV, "lost"),
            )
            .sort(),
      ).toEqual(["1.0.0", "1.1.0"]);
   }, 60_000);

   it("retires the record when its package has its row again, so deleting the package does not bring it back", async () => {
      const s = await bootAfterLoss();
      const repository = repositoryOf(s);
      const environment = await repository.getEnvironmentByName(ENV);
      await repository.ensurePackage(environment!.id, "lost");
      await s.deletePackageFromDatabase(ENV, "lost");
      expect(await rowsMissing(s)).toEqual([]);
   }, 60_000);

   it("keeps the record while its package only loads, and after that load fails", async () => {
      const s = await bootAfterLoss();
      const environment = await s.getEnvironment(parseEnvironmentName(ENV));
      const transition = (type: string) =>
         (
            environment as unknown as {
               transition(name: string, event: { type: string }): void;
            }
         ).transition("lost", { type });
      // A read began loading the folder: a /status poll now must not retire.
      transition("beginLoad");
      expect(await rowsMissing(s)).toEqual([`${ENV}/lost`]);
      // The load failed (the folder holds versions, no manifest of its own).
      transition("unregister");
      expect(await rowsMissing(s)).toEqual([`${ENV}/lost`]);
      // A real read of it fails the same way and keeps the record too.
      await environment
         .getPackage(parsePackageName("lost"), false)
         .catch(() => undefined);
      expect(await rowsMissing(s)).toEqual([`${ENV}/lost`]);
      // Only a load that serves recovers it.
      transition("beginLoad");
      transition("loaded");
      expect(await rowsMissing(s)).toEqual([]);
   }, 60_000);

   it("retires the environment's records when it is deleted", async () => {
      const s = await bootAfterLoss();
      expect(await rowsMissing(s)).toEqual([`${ENV}/lost`]);
      await s.deleteEnvironment(ENV);
      expect(await rowsMissing(s)).toEqual([]);
   }, 60_000);
});
