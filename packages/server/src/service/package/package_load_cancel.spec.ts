// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package load cancelled at its deadline (`packageLoad.timeoutMs`) or by
 * its client, against a real `Environment` and a real `Package.create`: each
 * phase stops, nothing is committed, the package lock is free afterwards, and
 * the package keeps serving what it served before.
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
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import type { simpleGit } from "simple-git";

import { PackageLoadTimeoutError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { packageLoadProblems } from "../server_root/environment_store";
import { parsePackageName } from "../core/identity";
import { Package } from "./package";
import {
   packageLoadSignal,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";
import { PackageStatus } from "./package_lifecycle";
import { PackageSources } from "../package_sources";
import { PackageLoadPool } from "./load/package_load_pool";

const GOOD_MODEL = `source: ones is duckdb.sql("SELECT 1 as x")\n`;
const NEW_MODEL = `source: twos is duckdb.sql("SELECT 2 as y")\n`;

function writePackage(dir: string, model: string): void {
   writePackageFiles(
      dir,
      { "model.malloy": model },
      { manifest: { name: "pkg", description: "deadline fixture" } },
   );
}

/** The lock is free: taken within a moment. */
async function lockIsFree(env: Environment): Promise<boolean> {
   return Promise.race([
      env.withPackageLock("pkg", async () => true),
      new Promise<boolean>((r) => setTimeout(() => r(false), 1000)),
   ]);
}

/** Holds a phase of the load until the load is cancelled, then goes on. */
function untilCancelled(): Promise<void> {
   const signal = packageLoadSignal();
   if (!signal) throw new Error("not inside a package load");
   return new Promise<void>((r) => {
      if (signal.aborted) r();
      else signal.addEventListener("abort", () => r(), { once: true });
   });
}

describe("a package load past its deadline", () => {
   let rootDir: string;
   let envPath: string;
   let restoreSettings: (() => void) | undefined;
   const spies: Mock<(...args: never[]) => unknown>[] = [];

   /** Every load from here on has `ms` to finish. */
   function deadline(ms: number): void {
      restoreSettings?.();
      ({ restore: restoreSettings } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: String(ms) },
      }));
   }

   /** Holds the next load's report discovery, a main-thread phase. */
   /**
    * Waits until `spy` is called (the load reached the phase the test
    * cancels in), failing at once with the load's own outcome if `operation`
    * settles first, rather than polling until the test times out.
    */
   async function reached(
      spy: { mock: { calls: unknown[] } },
      operation: Promise<unknown>,
   ): Promise<void> {
      let settled: { outcome: unknown } | undefined;
      operation.then(
         (value) => (settled = { outcome: value }),
         (error: unknown) => (settled = { outcome: error }),
      );
      while (spy.mock.calls.length === 0) {
         if (settled) {
            throw new Error(
               `The load settled before the phase this test cancels in: ${String(settled.outcome)}`,
            );
         }
         await new Promise((r) => setTimeout(r, 20));
      }
   }

   function holdDiscovery(): void {
      const proto = Package.prototype as unknown as {
         discoverReports: (...args: unknown[]) => Promise<unknown>;
      };
      const original = proto.discoverReports;
      const spy = spyOn(proto, "discoverReports").mockImplementation(
         async function (this: unknown, ...args: unknown[]) {
            await untilCancelled();
            return original.apply(this, args);
         },
      );
      spies.push(spy as unknown as Mock<(...args: never[]) => unknown>);
   }

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-deadline-"));
      envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
   });

   afterEach(async () => {
      for (const spy of spies.splice(0)) spy.mockRestore();
      restoreSettings?.();
      restoreSettings = undefined;
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("reads a touched model whose bytes did not change as unchanged, and an edited one as changed", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      writePackage(pkgDir, GOOD_MODEL);
      await env.addPackage("pkg");
      const serving = await env.getPackage(parsePackageName("pkg"), false);
      const model = path.join(pkgDir, "model.malloy");
      // Only its modification time moves.
      const later = new Date(Date.now() + 60_000);
      await fs.utimes(model, later, later);
      expect(await serving.servedFilesUnchanged()).toBe(true);
      await fs.writeFile(model, NEW_MODEL);
      expect(await serving.servedFilesUnchanged()).toBe(false);
   }, 30_000);

   it("does not read a change outside the package, through a link it refuses, as a change to it", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      writePackage(pkgDir, GOOD_MODEL);
      const outside = path.join(rootDir, "outside.txt");
      await fs.writeFile(outside, "before");
      await fs.symlink(outside, path.join(pkgDir, "out_link.txt"));
      await env.addPackage("pkg");
      const serving = await env.getPackage(parsePackageName("pkg"), false);
      await fs.writeFile(outside, "after, and longer");
      expect(await serving.servedFilesUnchanged()).toBe(true);
   }, 30_000);

   it("stops waiting for a reload's build manifest at its deadline, and keeps serving", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      writePackageFiles(
         pkgDir,
         { "model.malloy": GOOD_MODEL },
         {
            manifest: {
               name: "pkg",
               manifestLocation: path.join(rootDir, "manifest.json"),
            },
         },
      );
      // The first load's read fails (serves live); the reload's never answers.
      let hang = false;
      const fetches = spyOn(
         Environment.prototype as unknown as {
            fetchManifestEntriesWithTimeout: (
               ...args: unknown[]
            ) => Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      ).mockImplementation(() =>
         hang
            ? new Promise(() => {})
            : Promise.reject(new Error("no manifest yet")),
      );
      spies.push(fetches as unknown as Mock<(...args: never[]) => unknown>);
      await env.addPackage("pkg");
      const serving = await env.getPackage(parsePackageName("pkg"), false);
      hang = true;
      deadline(300);
      const failure = await withPackageLoadDeadline(
         "pkg",
         () => env.getPackage(parsePackageName("pkg"), true),
         { startedAt: performance.now() },
      ).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(await env.getPackage(parsePackageName("pkg"), false)).toBe(
         serving,
      );
   }, 30_000);

   it("stops waiting for the package lock, and leaves the lock free", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      writePackage(path.join(envPath, "pkg"), GOOD_MODEL);
      await env.addPackage("pkg");
      const serving = await env.getPackage(parsePackageName("pkg"), false);

      deadline(300);
      let release!: () => void;
      const held = env.withPackageLock(
         "pkg",
         () => new Promise<void>((r) => (release = r)),
      );
      // A reload request: its deadline runs from its arrival, lock wait included.
      const failure = await withPackageLoadDeadline(
         "pkg",
         () => env.getPackage(parsePackageName("pkg"), true),
         { startedAt: performance.now() },
      ).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).toBe(
         "waiting for the package lock",
      );
      release();
      await held;
      // The lock the cancelled wait would have taken is released, not held.
      expect(await lockIsFree(env)).toBe(true);
      expect(await env.getPackage(parsePackageName("pkg"), false)).toBe(
         serving,
      );
   });

   it("hands back a lock it asked for after its load was already cancelled", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      writePackage(path.join(envPath, "pkg"), GOOD_MODEL);
      await env.addPackage("pkg");
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      // Cancelled before the lock is even asked for, as a reload whose
      // client went away during the lookup ahead of it.
      const failure = await withPackageLoadDeadline(
         "pkg",
         async () => {
            disconnect.abort(gone);
            return env.withPackageLock("pkg", async () => "ran");
         },
         { disconnect: disconnect.signal, startedAt: performance.now() },
      ).catch((error: unknown) => error);
      expect(failure).toBe(gone);
      expect(await lockIsFree(env)).toBe(true);
   });

   it("removes a reinstall's downloaded tree when its wait for the lock is cancelled", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const good = path.join(rootDir, "good");
      writePackage(good, GOOD_MODEL);
      await env.installPackage("pkg", (staging) =>
         fs.cp(good, staging, { recursive: true }),
      );
      let release!: () => void;
      const held = env.withPackageLock(
         "pkg",
         () => new Promise<void>((r) => (release = r)),
      );
      // The client goes once the download is staged and the reinstall waits
      // for the held lock, however long the copy took.
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const failure = await withPackageLoadDeadline(
         "pkg",
         () =>
            env.installPackage("pkg", async (staging) => {
               await fs.cp(good, staging, { recursive: true });
               setTimeout(() => disconnect.abort(gone), 50);
            }),
         { disconnect: disconnect.signal, startedAt: performance.now() },
      ).catch((error: unknown) => error);
      expect(failure).toBe(gone);
      release();
      await held;
      const left = await fs
         .readdir(path.join(envPath, ".staging"))
         .catch(() => []);
      expect(left).toEqual([]);
   });

   it("stops a reload in a main-thread phase, keeps serving the last model and reports it in loadErrors with its code", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      writePackage(pkgDir, GOOD_MODEL);
      await env.addPackage("pkg");
      const serving = await env.getPackage(parsePackageName("pkg"), false);

      // A watch-mode save, reloaded as the watcher reloads it.
      await fs.writeFile(path.join(pkgDir, "model.malloy"), NEW_MODEL);
      deadline(4000);
      holdDiscovery();
      const failure = await env
         .getPackage(parsePackageName("pkg"), true)
         .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).toBe(
         "discovering reports",
      );

      expect(await env.getPackage(parsePackageName("pkg"), false)).toBe(
         serving,
      );
      expect(env.getPackageStatus("pkg")?.status).toBe(PackageStatus.SERVING);
      expect(await lockIsFree(env)).toBe(true);
      const [problem] = packageLoadProblems("testEnv", env);
      expect(problem).toMatchObject({
         package: "pkg",
         stale: true,
         codes: ["package-load-timeout"],
      });
      expect(problem.message).toContain("discovering reports");
   }, 30_000);

   it("reports a reload that ran out of time in loadErrors, but refuses no build for it, unless an earlier refusal stands", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      writePackage(pkgDir, GOOD_MODEL);
      await env.addPackage("pkg");

      deadline(4000);
      holdDiscovery();
      const timedOut = await env
         .getPackage(parsePackageName("pkg"), true)
         .catch((error: unknown) => error);
      expect(timedOut).toBeInstanceOf(PackageLoadTimeoutError);
      // The documented stale entry stays...
      expect(packageLoadProblems("testEnv", env)).toEqual([
         expect.objectContaining({
            package: "pkg",
            stale: true,
            codes: ["package-load-timeout"],
         }),
      ]);
      // ...but the files were never refused, so a build is not refused.
      expect(env.getBuildRefusingReloads().has("pkg")).toBe(false);

      // A reload whose files do not compile refuses them; a timeout after it
      // keeps that refusal.
      for (const spy of spies.splice(0)) spy.mockRestore();
      await fs.writeFile(
         path.join(pkgDir, "model.malloy"),
         'source: broken is duckdb.sql("SELECT 1") extend { dimension: y is nope }\n',
      );
      await env
         .getPackage(parsePackageName("pkg"), true)
         .catch(() => undefined);
      expect(env.getRefusedReloads().has("pkg")).toBe(true);
      await fs.writeFile(path.join(pkgDir, "model.malloy"), NEW_MODEL);
      holdDiscovery();
      const again = await env
         .getPackage(parsePackageName("pkg"), true)
         .catch((error: unknown) => error);
      expect(again).toBeInstanceOf(PackageLoadTimeoutError);
      expect(env.getBuildRefusingReloads().has("pkg")).toBe(true);
   }, 30_000);

   it("still counts a timed-out reload of edited files stale for a plan, while builds are not refused for it", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      writePackage(pkgDir, GOOD_MODEL);
      await env.addPackage("pkg");
      const serving = await env.getPackage(parsePackageName("pkg"), false);
      expect(env.servesOlderModel(serving)).toBe(false);

      // An edit whose reload runs out of time: the copy serving is older
      // than the files, so a replan or a run must not plan from them.
      await fs.writeFile(path.join(pkgDir, "model.malloy"), NEW_MODEL);
      deadline(4000);
      holdDiscovery();
      const failure = await env
         .getPackage(parsePackageName("pkg"), true)
         .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(await env.getPackage(parsePackageName("pkg"), false)).toBe(
         serving,
      );
      expect(env.servesOlderModel(serving)).toBe(true);
      expect(env.getRefusedReloads().has("pkg")).toBe(true);
      // The build's up-front refusal is for files a reload refused, not for
      // a reload that ran out of time.
      expect(env.getBuildRefusingReloads().has("pkg")).toBe(false);
   }, 30_000);

   it("records no refusal for a reload its client left, of files that did not change, and still records one for edited files", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      writePackage(pkgDir, GOOD_MODEL);
      await env.addPackage("pkg");
      holdDiscovery();
      const reloadLeft = async () => {
         const disconnect = new AbortController();
         const reloading = withPackageLoadDeadline(
            "pkg",
            () => env.getPackage(parsePackageName("pkg"), true),
            { disconnect: disconnect.signal, startedAt: performance.now() },
         );
         await reached(spies[0], reloading);
         disconnect.abort(new Error("client disconnected"));
         await reloading.catch(() => undefined);
         spies[0].mockClear();
      };

      // Unchanged files: back to serving, nothing to block a build.
      await reloadLeft();
      expect(env.getPackageStatus("pkg")?.status).toBe(PackageStatus.SERVING);
      expect(env.getRefusedReloads().has("pkg")).toBe(false);
      expect(packageLoadProblems("testEnv", env)).toEqual([]);

      // A description PATCH rewrote publisher.json for the copy that
      // serves: not an edit the cancelled reload left unserved.
      await env.updatePackage("pkg", {
         name: "pkg",
         description: "patched",
      } as Parameters<Environment["updatePackage"]>[1]);
      await reloadLeft();
      expect(env.getRefusedReloads().has("pkg")).toBe(false);

      // A file the served copy never had, every served model unchanged:
      // still reported stale.
      await fs.writeFile(path.join(pkgDir, "added.malloy"), NEW_MODEL);
      await reloadLeft();
      expect(env.getRefusedReloads().has("pkg")).toBe(true);
   }, 30_000);

   it("records no refusal for an unchanged package with a notebook and a dangling link, and keeps an unserved manifest edit through a PATCH", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      writePackage(pkgDir, GOOD_MODEL);
      await fs.writeFile(
         path.join(pkgDir, "story.malloynb"),
         '>>>malloy\nsource: nb is duckdb.sql("SELECT 1 as x")\n',
      );
      await fs.symlink(
         path.join(rootDir, "nowhere"),
         path.join(pkgDir, "dangling"),
      );
      await env.addPackage("pkg");
      holdDiscovery();
      const reloadLeft = async () => {
         const disconnect = new AbortController();
         const reloading = withPackageLoadDeadline(
            "pkg",
            () => env.getPackage(parsePackageName("pkg"), true),
            { disconnect: disconnect.signal, startedAt: performance.now() },
         );
         await reached(spies[0], reloading);
         disconnect.abort(new Error("client disconnected"));
         await reloading.catch(() => undefined);
         spies[0].mockClear();
      };
      await reloadLeft();
      expect(env.getRefusedReloads().has("pkg")).toBe(false);

      // An edit to publisher.json on disk that no load served, then a PATCH
      // that does not touch it: the edit is still unserved.
      const manifestPath = path.join(pkgDir, "publisher.json");
      const manifest = JSON.parse(await fs.readFile(manifestPath, "utf8"));
      await fs.writeFile(
         manifestPath,
         JSON.stringify({ ...manifest, description: "edited on disk" }),
      );
      await env.updatePackage("pkg", {
         name: "pkg",
      } as Parameters<Environment["updatePackage"]>[1]);
      await reloadLeft();
      expect(env.getRefusedReloads().has("pkg")).toBe(true);
   }, 30_000);

   it("installs no reload whose deadline passes while its bindings are prepared", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      writePackage(pkgDir, GOOD_MODEL);
      await env.addPackage("pkg");
      const serving = await env.getPackage(parsePackageName("pkg"), false);
      await fs.writeFile(path.join(pkgDir, "model.malloy"), NEW_MODEL);
      // The compile finished; the configured manifest's read comes back
      // after the client has gone.
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const binds = spyOn(
         Environment.prototype as unknown as {
            bindManifestIfConfigured: (...args: unknown[]) => Promise<void>;
         },
         "bindManifestIfConfigured",
      ).mockImplementation(async () => {
         disconnect.abort(gone);
      });
      spies.push(binds as unknown as Mock<(...args: never[]) => unknown>);
      await expect(
         withPackageLoadDeadline(
            "pkg",
            () => env.getPackage(parsePackageName("pkg"), true),
            { disconnect: disconnect.signal, startedAt: performance.now() },
         ),
      ).rejects.toBe(gone);
      expect(binds).toHaveBeenCalled();
      expect(await env.getPackage(parsePackageName("pkg"), false)).toBe(
         serving,
      );
   }, 30_000);

   it("stops the package's database probes when its worker's job fails", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      writePackage(path.join(envPath, "pkg"), GOOD_MODEL);
      await env.addPackage("pkg");
      let probeSignal: AbortSignal | undefined;
      const probes = spyOn(
         Package as unknown as {
            readDatabases: (...args: unknown[]) => Promise<unknown[]>;
         },
         "readDatabases",
      ).mockImplementation((...args: unknown[]) => {
         probeSignal = args[2] as AbortSignal | undefined;
         return new Promise<unknown[]>(() => {});
      });
      spies.push(probes as unknown as Mock<(...args: never[]) => unknown>);
      const pool = spyOn(
         PackageLoadPool.prototype,
         "loadPackage",
      ).mockRejectedValue(new Error("Package-load worker exited unexpectedly"));
      spies.push(pool as unknown as Mock<(...args: never[]) => unknown>);
      await expect(
         env.getPackage(parsePackageName("pkg"), true),
      ).rejects.toThrow();
      expect(probeSignal).toBeDefined();
      expect(probeSignal!.aborted).toBe(true);
   }, 15_000);

   it("stops waiting for the package's database probes when the load is cancelled", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      writePackage(path.join(envPath, "pkg"), GOOD_MODEL);
      await env.addPackage("pkg");
      // A probe that never answers on its own, as a count over a large file.
      const probes = spyOn(
         Package as unknown as {
            readDatabases: (...args: unknown[]) => Promise<unknown[]>;
         },
         "readDatabases",
      ).mockImplementation(() => new Promise<unknown[]>(() => {}));
      spies.push(probes as unknown as Mock<(...args: never[]) => unknown>);
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const reloading = withPackageLoadDeadline(
         "pkg",
         () => env.getPackage(parsePackageName("pkg"), true),
         { disconnect: disconnect.signal, startedAt: performance.now() },
      );
      await reached(probes, reloading);
      disconnect.abort(gone);
      await expect(reloading).rejects.toBe(gone);
      expect(await lockIsFree(env)).toBe(true);
   }, 15_000);

   it("rolls a publish back when its client disconnects, leaving the old tree serving and no staging", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const good = path.join(rootDir, "good");
      const next = path.join(rootDir, "next");
      writePackage(good, GOOD_MODEL);
      writePackage(next, NEW_MODEL);
      await env.installPackage("pkg", (staging) =>
         fs.cp(good, staging, { recursive: true }),
      );
      const serving = await env.getPackage(parsePackageName("pkg"), false);

      holdDiscovery();
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const publishing = withPackageLoadDeadline(
         "pkg",
         () =>
            env.installPackage("pkg", (staging) =>
               fs.cp(next, staging, { recursive: true }),
            ),
         { disconnect: disconnect.signal },
      );
      // Once the load is held in its main-thread phase, the client goes.
      await reached(spies[0], publishing);
      disconnect.abort(gone);
      await expect(publishing).rejects.toBe(gone);

      // Nothing committed: the old model serves from the old tree.
      expect(await env.getPackage(parsePackageName("pkg"), false)).toBe(
         serving,
      );
      expect(
         await fs.readFile(path.join(envPath, "pkg", "model.malloy"), "utf-8"),
      ).toBe(GOOD_MODEL);
      expect(env.getPackageStatus("pkg")?.status).toBe(PackageStatus.SERVING);
      expect(await lockIsFree(env)).toBe(true);
      const staging = path.join(envPath, ".staging");
      const left = await fs.readdir(staging).catch(() => []);
      expect(left).toEqual([]);
   }, 30_000);

   it("rolls a reload from a location back when its manifest bind is held past the deadline, the old tree and copy serving", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const good = path.join(rootDir, "good");
      const next = path.join(rootDir, "next");
      writePackage(good, GOOD_MODEL);
      // The new tree names a host manifest, which its install binds.
      writePackageFiles(
         next,
         { "model.malloy": NEW_MODEL },
         {
            manifest: {
               name: "pkg",
               manifestLocation: path.join(rootDir, "manifest.json"),
            },
         },
      );
      await env.installPackage("pkg", (staging) =>
         fs.cp(good, staging, { recursive: true }),
      );
      const serving = await env.getPackage(parsePackageName("pkg"), false);

      // The manifest's fetch answers only once the load is cancelled.
      const proto = Environment.prototype as unknown as {
         fetchManifestEntriesWithTimeout: (...args: unknown[]) => unknown;
      };
      const fetch = spyOn(
         proto,
         "fetchManifestEntriesWithTimeout",
      ).mockImplementation(() =>
         untilCancelled().then(() => new Promise(() => {})),
      );
      spies.push(fetch as unknown as Mock<(...args: never[]) => unknown>);
      deadline(1500);
      const failure = await withPackageLoadDeadline(
         "pkg",
         () =>
            env.installPackage("pkg", (staging) =>
               fs.cp(next, staging, { recursive: true }),
            ),
         { startedAt: performance.now() },
      ).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(fetch).toHaveBeenCalledTimes(1);

      // Never committed: the old copy serves, from the old tree.
      expect(await env.getPackage(parsePackageName("pkg"), false)).toBe(
         serving,
      );
      expect(
         await fs.readFile(path.join(envPath, "pkg", "model.malloy"), "utf-8"),
      ).toBe(GOOD_MODEL);
      expect(env.getPackageStatus("pkg")?.status).toBe(PackageStatus.SERVING);
      expect(await lockIsFree(env)).toBe(true);
   }, 30_000);

   it("refuses the commit of a publish cancelled after its last phase, and rolls it back", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const good = path.join(rootDir, "good");
      const next = path.join(rootDir, "next");
      writePackage(good, GOOD_MODEL);
      writePackage(next, NEW_MODEL);
      await env.installPackage("pkg", (staging) =>
         fs.cp(good, staging, { recursive: true }),
      );
      const serving = await env.getPackage(parsePackageName("pkg"), false);

      // The client goes once the load is done, just before it commits: only
      // the commit's own check stands between it and serving the new tree.
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const proto = Environment.prototype as unknown as {
         attachDeploymentFacts: (...args: unknown[]) => void;
      };
      const original = proto.attachDeploymentFacts;
      const spy = spyOn(proto, "attachDeploymentFacts").mockImplementation(
         function (this: unknown, ...args: unknown[]) {
            if (packageLoadSignal()) disconnect.abort(gone);
            return original.apply(this, args);
         },
      );
      spies.push(spy as unknown as Mock<(...args: never[]) => unknown>);
      await expect(
         withPackageLoadDeadline(
            "pkg",
            () =>
               env.installPackage("pkg", (staging) =>
                  fs.cp(next, staging, { recursive: true }),
               ),
            { disconnect: disconnect.signal },
         ),
      ).rejects.toBe(gone);
      expect(await env.getPackage(parsePackageName("pkg"), false)).toBe(
         serving,
      );
      expect(
         await fs.readFile(path.join(envPath, "pkg", "model.malloy"), "utf-8"),
      ).toBe(GOOD_MODEL);
      expect(await lockIsFree(env)).toBe(true);
   }, 30_000);

   it("kills the fetch of a publish at the deadline, and installs nothing", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      // A clone that never finishes: only the load's signal ends it.
      let killed = false;
      const git = ((options: { abort?: AbortSignal }) => ({
         env() {
            return this;
         },
         clone(
            _url: string,
            _dir: string,
            _options: unknown,
            callback: (err: Error | null) => void,
         ) {
            options.abort?.addEventListener("abort", () => {
               killed = true;
               callback(new Error("GitPluginError: Abort signal received"));
            });
         },
      })) as unknown as typeof simpleGit;
      const sources = new PackageSources({ simpleGit: git }, (p) => p);

      // The clone never finishes, so a deadline with room for a slow
      // runner's staging setup still ends in the clone.
      deadline(1500);
      // A publish request: its deadline runs from its arrival, fetch included.
      const failure = await withPackageLoadDeadline(
         "pkg",
         () =>
            env.installPackage("pkg", (staging) =>
               sources.fetchForPublish(
                  "testEnv",
                  "pkg",
                  "https://github.com/owner/repo",
                  staging,
                  packageLoadSignal(),
               ),
            ),
         { startedAt: performance.now() },
      ).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).toBe(
         "fetching the package",
      );
      expect(killed).toBe(true);
      expect(env.peekPackage("pkg")).toBeUndefined();
      const left = await fs
         .readdir(path.join(envPath, ".staging"))
         .catch(() => []);
      expect(left).toEqual([]);
   });
});
