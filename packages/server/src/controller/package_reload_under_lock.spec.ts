// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A reload of a package installed from a location reinstalls it, keeping the
 * manifest it binds. It used to read that `manifestLocation` with no lock and
 * hand it to the install, which applied it under the package lock later: a
 * PATCH of the manifest that landed in between was undone, and the package
 * rebound to the previous manifest. And a package deleted in between was
 * installed again. The install now reads both under the lock.
 *
 * Driven through the real controller over a real Environment. Something holds
 * the package lock while a PATCH (or a delete) queues behind it; the reload
 * reads, and its download releases the hold, so the PATCH (or delete) lands
 * between the reload's read and its swap.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { PackageNotFoundError } from "../errors";
import { Environment } from "../service/environment";
import type { PackageAdmin } from "../service/environment_ports";
import { fakeOf } from "../test_helpers/store_fakes";
import { writePackageFiles } from "../test_helpers/temp_package";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { PackageController } from "./package.controller";

const MODEL = `source: base is duckdb.sql("SELECT 1 AS a")\n`;

function emptyManifest(file: string): string {
   fs.writeFileSync(
      file,
      JSON.stringify({
         builtAt: new Date().toISOString(),
         strict: false,
         entries: {},
      }),
   );
   return file;
}

describe("a reload racing a change to the package", () => {
   let root: string;
   let source: string;
   let env: Environment;
   let manifestA: string;
   let manifestB: string;
   /** Resolves the hold on the package lock; the reload's download calls it. */
   let releaseHold: () => void;
   let controller: PackageController;

   beforeEach(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "reload-under-lock-")),
      );
      source = path.join(root, "source");
      writePackageFiles(source, { "m.malloy": MODEL }, { name: "pkg" });
      manifestA = emptyManifest(path.join(root, "a.manifest.json"));
      manifestB = emptyManifest(path.join(root, "b.manifest.json"));
      fs.mkdirSync(path.join(root, "env"));
      env = await Environment.create("testEnv", path.join(root, "env"), []);
      await env.installPackage(
         "pkg",
         async (staging) => fs.cpSync(source, staging, { recursive: true }),
         { update: { location: source, manifestLocation: manifestA } },
      );
      releaseHold = () => {};
      const store = fakeOf<PackageAdmin>({
         getEnvironment: async () => env,
         downloadPackageInto: async (
            _environment: string,
            _package: string,
            location: string,
            target: string,
         ) => {
            fs.cpSync(location, target, { recursive: true });
            // The reload has read the package by now.
            releaseHold();
         },
      } as never);
      controller = new PackageController(store, testRetrieval(store));
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      fs.rmSync(root, { recursive: true, force: true });
   });

   /** Hold the package lock until the reload's download runs. */
   function holdLock(): Promise<void> {
      const held = new Promise<void>((resolve) => {
         releaseHold = resolve;
      });
      return env.withPackageLock("pkg", () => held);
   }

   const tick = () => new Promise((resolve) => setTimeout(resolve, 20));

   it("keeps a manifest PATCH that lands between the reload's read and its swap", async () => {
      expect(
         env.peekPackage("pkg")?.getPackageMetadata().manifestLocation,
      ).toBe(manifestA);
      const hold = holdLock();
      const patch = env.updatePackage("pkg", { manifestLocation: manifestB });
      await tick(); // the PATCH is queued on the lock
      const reload = controller.reloadPackage("testEnv", "pkg");
      await Promise.all([hold, patch]);
      const reloaded = await reload;

      expect(reloaded.mode).toBe("reinstalled");
      expect(reloaded.metadata.manifestLocation).toBe(manifestB);
      expect(
         env.peekPackage("pkg")?.getPackageMetadata().manifestLocation,
      ).toBe(manifestB);
   });

   it("answers 404 for a package deleted between the reload's read and its swap, never installing it again", async () => {
      const hold = holdLock();
      const deleted = env.deletePackage("pkg");
      await tick(); // the delete is queued on the lock
      const reload = controller.reloadPackage("testEnv", "pkg");
      await Promise.all([hold, deleted]);

      await expect(reload).rejects.toBeInstanceOf(PackageNotFoundError);
      expect(env.peekPackage("pkg")).toBeUndefined();
      expect(fs.existsSync(path.join(root, "env", "pkg"))).toBe(false);
   });
});
