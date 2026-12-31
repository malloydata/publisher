// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A configured package from a remote location (GitHub here; gs:// and s3://
 * take the same path) is fetched once at boot into a staging mount and
 * published from it. When that publish fails on a transient database error,
 * the package is published again in the background, within the same retry
 * window a local package's boot publish and a first load get, from the
 * files fetched at boot: the location is not fetched again, and the package
 * is not left failed until a restart. Its mount is kept while a retry may
 * still read it, and removed once the package publishes.
 *
 * A remote package whose boot publish fails for any other reason is refused
 * until the next `--init`, as before: its files cannot change, so nothing
 * retries it, and its mount is removed at once.
 *
 * The clone is faked (`simpleGit`); the publish's failure is injected on
 * `VersionService.publish`.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { simpleGit } from "simple-git";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { EnvironmentStore } from "./environment_store";
import { parseEnvironmentName, parsePackageName } from "../core/identity";
import { setTransientRetryPolicyForTesting } from "../package/transient_retry";
import { VersionService } from "../versions/version_service";

const ENV = "org";
const PKG = "remote";

let root: string;
let restoreSettings: (() => void) | undefined;
let store: EnvironmentStore | undefined;
/** Clones the fake git ran. */
let clones = 0;

const fakeGit = (() => ({
   env() {
      return this;
   },
   clone: (
      _repoUrl: string,
      dir: string,
      _opts: unknown,
      cb: (err: Error | null) => void,
   ) => {
      clones++;
      writePackageFiles(
         path.join(dir, PKG),
         {
            "model.malloy": `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`,
         },
         { manifest: { name: PKG, version: "1.0.0" } },
      );
      cb(null);
   },
})) as unknown as typeof simpleGit;

function tooManyClients(): Error {
   return Object.assign(new Error("sorry, too many clients already"), {
      code: "53300",
   });
}

async function openStore(): Promise<EnvironmentStore> {
   fs.writeFileSync(
      path.join(root, "server", "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: [
                  {
                     name: PKG,
                     location: `https://github.com/example/repo/tree/main/${PKG}`,
                  },
               ],
               connections: [],
            },
         ],
      }),
   );
   restoreSettings = installSettings({
      env: {},
      cwd: path.join(root, "server"),
   }).restore;
   store = startedStore(
      new EnvironmentStore(path.join(root, "server"), { simpleGit: fakeGit }),
   );
   await store.finishedInitialization;
   return store;
}

async function eventually(what: string, check: () => Promise<boolean>) {
   const deadline = Date.now() + 15_000;
   while (!(await check())) {
      if (Date.now() > deadline) throw new Error(`never: ${what}`);
      await new Promise((resolve) => setTimeout(resolve, 25));
   }
}

/** The configured-package mounts left under the environment's staging folder. */
function retainedMounts(s: EnvironmentStore): string[] {
   const environment = s.getLoadedEnvironments()[0];
   const staging = path.join(environment.getEnvironmentPath(), ".staging");
   if (!fs.existsSync(staging)) return [];
   return fs.readdirSync(staging).filter((n) => n.startsWith(".configured"));
}

async function serves(s: EnvironmentStore): Promise<boolean> {
   const environment = await s.getEnvironment(parseEnvironmentName(ENV), false);
   try {
      await environment.getPackage(parsePackageName(PKG), false);
      return true;
   } catch {
      return false;
   }
}

beforeEach(() => {
   clones = 0;
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "remote-publish-retry-")),
   );
   fs.mkdirSync(path.join(root, "server"));
   setTransientRetryPolicyForTesting({
      firstDelayMs: 50,
      maxDelayMs: 100,
      windowMs: 400,
   });
});

afterEach(async () => {
   if (store) {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
      store = undefined;
   }
   restoreSettings?.();
   restoreSettings = undefined;
   setTransientRetryPolicyForTesting(undefined);
   fs.rmSync(root, { recursive: true, force: true });
});

describe("a remote configured package whose boot publish failed", () => {
   it("on a transient database error is published again in the background from what boot fetched, and serves", async () => {
      let failures = 3;
      const real = VersionService.prototype.publish;
      const publish = spyOn(
         VersionService.prototype,
         "publish",
      ).mockImplementation(function (this: VersionService, ...args) {
         if (args[0] === PKG && failures > 0) {
            failures--;
            return Promise.reject(tooManyClients());
         }
         return real.apply(this, args);
      });
      try {
         const s = await openStore();
         // Not reported while it is retried.
         expect((await s.getStatus()).loadErrors ?? []).toEqual([]);
         await eventually("the package serves", () => serves(s));
         expect(publish.mock.calls.length).toBe(4);
         // Published from the files boot fetched: one clone.
         expect(clones).toBe(1);
         expect((await s.getStatus()).loadErrors ?? []).toEqual([]);
         // Its mount goes once it is published.
         await eventually("the mount is removed", async () => {
            return retainedMounts(s).length === 0;
         });
      } finally {
         publish.mockRestore();
      }
   });

   it("on a transient error past the retry window is reported transient", async () => {
      const publish = spyOn(
         VersionService.prototype,
         "publish",
      ).mockImplementation(() => Promise.reject(tooManyClients()));
      try {
         const s = await openStore();
         await eventually(
            "the retry window passes",
            async () => ((await s.getStatus()).loadErrors ?? []).length > 0,
         );
         expect((await s.getStatus()).loadErrors).toEqual([
            expect.objectContaining({
               environment: ENV,
               package: PKG,
               transient: true,
               attempts: expect.any(Number),
               lastError: "sorry, too many clients already",
            }),
         ]);
         expect(publish.mock.calls.length).toBeGreaterThan(1);
         expect(clones).toBe(1);
      } finally {
         publish.mockRestore();
      }
   });

   it("is refused, and its kept copy removed, once a retry fails for another reason", async () => {
      let calls = 0;
      const publish = spyOn(
         VersionService.prototype,
         "publish",
      ).mockImplementation(() =>
         Promise.reject(
            ++calls === 1
               ? tooManyClients()
               : new Error("remote boot refusal: ghost_table"),
         ),
      );
      try {
         const s = await openStore();
         await eventually(
            "the retry fails",
            async () => ((await s.getStatus()).loadErrors ?? []).length > 0,
         );
         expect((await s.getStatus()).loadErrors).toEqual([
            expect.objectContaining({
               package: PKG,
               message: expect.stringContaining("ghost_table"),
            }),
         ]);
         await eventually("the kept copy is removed", async () => {
            return retainedMounts(s).length === 0;
         });
         // A read answers the refusal and publishes nothing.
         expect(await serves(s)).toBe(false);
         await new Promise((resolve) => setTimeout(resolve, 300));
         expect(calls).toBe(2);
      } finally {
         publish.mockRestore();
      }
   });

   it("for any other reason is refused until the next --init, and its mount removed", async () => {
      const publish = spyOn(
         VersionService.prototype,
         "publish",
      ).mockImplementation(() =>
         Promise.reject(new Error("remote boot refusal: ghost_table")),
      );
      try {
         const s = await openStore();
         await new Promise((resolve) => setTimeout(resolve, 300));
         expect(publish).toHaveBeenCalledTimes(1);
         expect((await s.getStatus()).loadErrors).toEqual([
            expect.objectContaining({
               package: PKG,
               message: expect.stringContaining("ghost_table"),
            }),
         ]);
         expect((await s.getStatus()).loadErrors?.[0]).not.toHaveProperty(
            "transient",
         );
         expect(retainedMounts(s)).toEqual([]);
         expect(await serves(s)).toBe(false);
         expect(publish).toHaveBeenCalledTimes(1);
      } finally {
         publish.mockRestore();
      }
   });
});
