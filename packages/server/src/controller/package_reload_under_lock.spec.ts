// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A reload of a package installed from a location reinstalls it, keeping the
 * manifest it binds. It used to read that `manifestLocation` with no lock and
 * hand it to the install, which applied it under the package lock later: a
 * PATCH of the manifest that landed in between was undone, and the package
 * rebound to the previous manifest. And a package deleted in between was
 * installed again, or installed over a package registered again under its
 * name. The install now reads all of it under the lock.
 *
 * Driven through the real controller over a real Environment. Something holds
 * the package lock while a PATCH (or a delete) queues behind it; the reload
 * reads, and its download releases the hold, so the PATCH (or delete) lands
 * between the reload's read and its swap.
 */
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
   type Mock,
} from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { PackageNotFoundError } from "../errors";
import { Environment } from "../service/environment/environment";
import { withPackageLoadDeadline } from "../service/sessions/package_load_deadline";
import { installSettings } from "../test_helpers/settings_env";
import type { PackageAdmin } from "../service/server_root/environment_ports";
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

   it("keeps an install from another location that lands between the reload's read and its swap", async () => {
      const elsewhere = path.join(root, "elsewhere");
      writePackageFiles(elsewhere, { "m.malloy": MODEL }, { name: "pkg" });
      const hold = holdLock();
      // What a reinstall from another location leaves, under the lock.
      const moved = env.withPackageLock("pkg", async () => {
         const served = env.peekPackage("pkg")!;
         served.setPackageMetadata({
            ...served.getPackageMetadata(),
            location: elsewhere,
         });
      });
      await tick(); // the move is queued on the lock
      const reload = controller.reloadPackage("testEnv", "pkg");
      await Promise.all([hold, moved]);
      const reloaded = await reload;

      expect(reloaded.metadata.location).toBe(elsewhere);
      expect(env.peekPackage("pkg")?.getPackageMetadata().location).toBe(
         elsewhere,
      );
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

   it("answers 404 for a package deleted and registered again between the reload's read and its swap, leaving the new one as it is", async () => {
      // The new package, from another directory, binding another manifest.
      const replacement = path.join(root, "replacement");
      writePackageFiles(replacement, { "r.malloy": MODEL }, { name: "pkg" });
      const hold = holdLock();
      const deleted = env.deletePackage("pkg");
      const registered = env.installPackage(
         "pkg",
         async (staging) =>
            fs.cpSync(replacement, staging, { recursive: true }),
         { update: { location: replacement, manifestLocation: manifestB } },
      );
      await tick(); // the delete and the register are queued on the lock
      const reload = controller.reloadPackage("testEnv", "pkg");
      await Promise.all([hold, deleted, registered]);

      await expect(reload).rejects.toBeInstanceOf(PackageNotFoundError);
      const served = env.peekPackage("pkg");
      expect(served?.getPackageMetadata().location).toBe(replacement);
      expect(served?.getManifestLocation()).toBe(manifestB);
      // The new package's tree, not the deleted one's the reload fetched.
      expect(fs.existsSync(path.join(root, "env", "pkg", "r.malloy"))).toBe(
         true,
      );
      expect(fs.existsSync(path.join(root, "env", "pkg", "m.malloy"))).toBe(
         false,
      );
   });
});

/**
 * A reload binds the manifest kept under the package lock, before it commits,
 * never the one the downloaded publisher.json names: its load's deadline
 * judges that bind, and a PATCH that cleared the manifest stays cleared.
 */
describe("a reload binds the kept manifest, not the downloaded file's", () => {
   let root: string;
   let source: string;
   let env: Environment;
   let manifestA: string;
   let manifestB: string;
   let controller: PackageController;
   let restoreSettings: (() => void) | undefined;
   const spies: Mock<(...args: never[]) => unknown>[] = [];

   beforeEach(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "reload-kept-manifest-")),
      );
      source = path.join(root, "source");
      manifestA = emptyManifest(path.join(root, "a.manifest.json"));
      manifestB = emptyManifest(path.join(root, "b.manifest.json"));
      // The location's own publisher.json names A, which every download
      // brings back.
      writePackageFiles(
         source,
         { "m.malloy": MODEL },
         { manifest: { name: "pkg", manifestLocation: manifestA } },
      );
      fs.mkdirSync(path.join(root, "env"));
      env = await Environment.create("testEnv", path.join(root, "env"), []);
      await env.installPackage(
         "pkg",
         async (staging) => fs.cpSync(source, staging, { recursive: true }),
         { update: { location: source } },
      );
      const store = fakeOf<PackageAdmin>({
         getEnvironment: async () => env,
         downloadPackageInto: async (
            _environment: string,
            _package: string,
            location: string,
            target: string,
         ) => fs.cpSync(location, target, { recursive: true }),
      } as never);
      controller = new PackageController(store, testRetrieval(store));
   });

   afterEach(async () => {
      for (const spy of spies.splice(0)) spy.mockRestore();
      restoreSettings?.();
      restoreSettings = undefined;
      await env?.closeAllConnections().catch(() => {});
      fs.rmSync(root, { recursive: true, force: true });
   });

   /** Every fetch of a manifest at these locations, in order. */
   function fetchesOf(hanging?: string): string[] {
      const proto = Environment.prototype as unknown as {
         fetchManifestEntriesWithTimeout: (location: string) => unknown;
      };
      const original = proto.fetchManifestEntriesWithTimeout;
      const fetched: string[] = [];
      const spy = spyOn(
         proto,
         "fetchManifestEntriesWithTimeout",
      ).mockImplementation(function (this: unknown, location: string) {
         fetched.push(location);
         // A location whose read never answers.
         if (location === hanging) return new Promise(() => {});
         return original.call(this, location);
      });
      spies.push(spy as unknown as Mock<(...args: never[]) => unknown>);
      return fetched;
   }

   it("keeps a PATCH that cleared the manifest: the reload binds none", async () => {
      await env.updatePackage("pkg", { manifestLocation: null });
      expect(env.peekPackage("pkg")?.getManifestLocation() ?? null).toBeNull();
      const fetched = fetchesOf();

      const reloaded = await controller.reloadPackage("testEnv", "pkg");

      expect(reloaded.mode).toBe("reinstalled");
      expect(reloaded.metadata.manifestLocation ?? null).toBeNull();
      const served = env.peekPackage("pkg");
      expect(served?.getManifestLocation() ?? null).toBeNull();
      expect(
         served?.materialization().binding.hasBoundTableNameManifest(),
      ).toBe(false);
      expect(fetched).not.toContain(manifestA);
      // Recorded too, so the next load binds none either.
      const onDisk = JSON.parse(
         fs.readFileSync(
            path.join(root, "env", "pkg", "publisher.json"),
            "utf8",
         ),
      );
      expect(onDisk.manifestLocation ?? null).toBeNull();
   }, 30_000);

   it("judges the kept manifest's bind against the deadline, never fetching the downloaded file's", async () => {
      await env.updatePackage("pkg", { manifestLocation: manifestB });
      // A's read never answers: a reload that binds it runs past its deadline.
      const fetched = fetchesOf(manifestA);
      ({ restore: restoreSettings } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "3000" },
      }));

      const reloaded = await withPackageLoadDeadline(
         "pkg",
         () => controller.reloadPackage("testEnv", "pkg"),
         { startedAt: performance.now() },
      );

      expect(reloaded.mode).toBe("reinstalled");
      expect(reloaded.metadata.manifestLocation).toBe(manifestB);
      expect(env.peekPackage("pkg")?.getManifestLocation()).toBe(manifestB);
      expect(fetched).toContain(manifestB);
      expect(fetched).not.toContain(manifestA);
   }, 30_000);
});
