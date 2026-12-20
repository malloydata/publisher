// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The deprecated PATCH of a versioned package binds a manifest to the
 * package's `latest`. It read `latest` with no lock and bound it later, so a
 * move of `latest` in between left it binding the version that had just
 * stopped being `latest`. The PATCH now resolves and binds `latest` under the
 * package's lock, and a move of `latest` (setLatest) takes the same lock.
 *
 * Driven through the real controller over a real Environment and registry.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "../service/environment/environment";
import type { PackageAdmin } from "../service/server_root/environment_ports";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../storage/DatabaseInterface";
import { fakeOf } from "../test_helpers/store_fakes";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { PackageController } from "./package.controller";

const ENV_NAME = "testEnv";
const PKG = "sales";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let controller: PackageController;

async function publish(version: string) {
   const dir = path.join(root, "sources", version);
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name: PKG, version }),
   );
   fs.writeFileSync(
      path.join(dir, "model.malloy"),
      `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`,
   );
   await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(dir, stagingPath, { recursive: true });
      },
      { sourceLocation: dir, promotion: "explicit" },
   );
}

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("patch-latest-lock-", {
      id: "env-1",
      name: ENV_NAME,
   }));
   env = await Environment.create(ENV_NAME, envPath, []);
   env.bindVersions(repo, "env-1", {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   const store = fakeOf<PackageAdmin>({
      publisherConfigIsFrozen: false,
      getEnvironment: async () => env,
   });
   controller = new PackageController(store, testRetrieval(store));
   await publish("1.0.0");
   await publish("2.0.0");
   await env.getVersionService()!.setLatest(PKG, "1.0.0");
});

afterEach(async () => {
   await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

describe("a versioned package's PATCH racing a move of latest", () => {
   it("binds the version that is latest when it binds", async () => {
      const versions = env.getVersionService()!;
      const manifest = path.join(root, "build.manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {},
         }),
      );

      // Pause the PATCH after it has resolved latest (1.0.0).
      let resume!: () => void;
      const paused = new Promise<void>((r) => (resume = r));
      let reachedPause!: () => void;
      const atPause = new Promise<void>((r) => (reachedPause = r));
      const realDescribe = env.describePackage.bind(env);
      let firstDescribe = true;
      spyOn(env, "describePackage").mockImplementation(async (...args) => {
         if (firstDescribe) {
            firstDescribe = false;
            reachedPause();
            await paused;
         }
         return realDescribe(...args);
      });
      // What latest was at the moment each bind ran.
      const binds: { bound: string; latestThen: string | null }[] = [];
      const realSetManifest = versions.setManifest.bind(versions);
      spyOn(versions, "setManifest").mockImplementation(
         async (packageName, version, ...rest) => {
            binds.push({
               bound: String(version),
               latestThen: await versions.latestOf(packageName),
            });
            return realSetManifest(packageName, version, ...rest);
         },
      );

      // The move's attempt at the package lock, and its registry write.
      let moveStarted = false;
      let attempted!: () => void;
      const moveAttemptedLock = new Promise<void>((r) => (attempted = r));
      const realLock = env.withPackageLock.bind(env);
      spyOn(env, "withPackageLock").mockImplementation((name, fn) => {
         if (moveStarted && name === PKG) attempted();
         return realLock(name, fn);
      });
      let wroteLatest = false;
      const registry = (
         versions as unknown as {
            registry: { setLatestVersion: (...a: unknown[]) => unknown };
         }
      ).registry;
      const realSetLatest = registry.setLatestVersion.bind(registry);
      spyOn(registry, "setLatestVersion").mockImplementation(
         async (...args: unknown[]) => {
            wroteLatest = true;
            return realSetLatest(...args);
         },
      );

      const patch = controller.updatePackage(ENV_NAME, PKG, {
         manifestLocation: manifest,
      });
      await atPause;
      let moved: Promise<unknown> | undefined;
      try {
         moveStarted = true;
         moved = versions.setLatest(PKG, "2.0.0");
         // The move reaches the package lock the paused PATCH holds, and
         // waits there: it does not write latest until the PATCH binds.
         await Promise.race([
            moveAttemptedLock,
            moved.then(() => {
               throw new Error("the move settled without the package lock");
            }),
         ]);
         await new Promise((r) => setTimeout(r, 20));
         expect(wroteLatest).toBe(false);
      } finally {
         resume();
      }
      await patch;
      await moved;

      expect(binds).toHaveLength(1);
      expect(binds[0]!.latestThen).toBe(binds[0]!.bound);
      expect(await versions.latestOf(PKG)).toBe("2.0.0");
   });
});
