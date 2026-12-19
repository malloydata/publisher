// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { PUBLISHER_DATA_DIR } from "../constants";
import { installSettings } from "../test_helpers/settings_env";
import { startedStore } from "../test_helpers/started_store";
import type { Environment } from "./environment/environment";
import { EnvironmentStore } from "./server_root/environment_store";
import { parseEnvironmentName, parsePackageName } from "./core/identity";
import { VersionService } from "./versions/version_service";

/**
 * Watch mode serves a local package from its source directory, by its
 * location: nothing is linked or copied under `publisher_data/`, it takes
 * effect on any boot (no `--init`), and an older release's link at the
 * package's folder is still read.
 */

const ENV = "watched";
const PKG = "sales";

let root: string;
let serverRoot: string;
let source: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(() => {
   root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "watch-loc-")));
   serverRoot = path.join(root, "server");
   source = path.join(root, "author", PKG);
   fs.mkdirSync(serverRoot, { recursive: true });
   fs.mkdirSync(source, { recursive: true });
   fs.writeFileSync(
      path.join(source, "publisher.json"),
      JSON.stringify({ name: PKG, version: "1.0.0" }),
   );
   fs.writeFileSync(
      path.join(source, "model.malloy"),
      'source: s1 is duckdb.sql("SELECT 1 as n")\n',
   );
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: [{ name: PKG, location: source }],
               connections: [],
            },
         ],
      }),
   );
});

afterEach(async () => {
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

/** Boot a store over `serverRoot`, watching the environment or not. */
async function boot(
   watch: boolean,
   { clean = true }: { clean?: boolean } = {},
): Promise<Environment> {
   await closeStore();
   restoreSettings?.();
   restoreSettings = installSettings({
      cwd: serverRoot,
      env: watch ? { PUBLISHER_WATCH_ENVIRONMENTS: ENV } : {},
   }).restore;
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
   if (clean) expect((await store.getStatus()).loadErrors).toBeUndefined();
   return store.getEnvironment(parseEnvironmentName(ENV));
}

async function closeStore(): Promise<void> {
   if (!store) return;
   const current = store;
   store = undefined;
   for (const env of current.getLoadedEnvironments()) {
      await env.closeAllConnections();
   }
   await (
      current as unknown as { storageManager: { close(): Promise<void> } }
   ).storageManager.close();
}

const packageFolder = () => path.join(serverRoot, PUBLISHER_DATA_DIR, ENV, PKG);

/** Whether anything, a link included, is at `target`. */
const present = (target: string) => {
   try {
      fs.lstatSync(target);
      return true;
   } catch {
      return false;
   }
};

/** An older release's watch mount: a link (a junction on Windows) to the source. */
function linkAsAnOlderReleaseDid(): void {
   fs.mkdirSync(path.dirname(packageFolder()), { recursive: true });
   fs.symlinkSync(
      source,
      packageFolder(),
      process.platform === "win32" ? "junction" : "dir",
   );
}

describe("watch mode by location", () => {
   it("serves a watched package from its source directory, with nothing placed under publisher_data", async () => {
      const env = await boot(true);
      const pkg = await env.getPackage(parsePackageName(PKG));
      expect(pkg.getPackagePath()).toBe(source);
      expect(env.packageRoot(PKG)).toBe(source);
      expect(env.isLive(PKG)).toBe(true);
      expect(present(packageFolder())).toBe(false);
   }, 30_000);

   it("recompiles a reload from the edited source, as a save in watch mode does", async () => {
      const env = await boot(true);
      await env.getPackage(parsePackageName(PKG));
      fs.writeFileSync(
         path.join(source, "extra.malloy"),
         'source: s2 is duckdb.sql("SELECT 2 as n")\n',
      );
      const reloaded = await env.getPackage(parsePackageName(PKG), true);
      expect(reloaded.getModelPaths().sort()).toEqual([
         "extra.malloy",
         "model.malloy",
      ]);
   }, 30_000);

   it("takes effect on a later boot with no --init, over the versions an unwatched boot published, which stay", async () => {
      // Unwatched: the configured package is published as its version.
      let env = await boot(false);
      expect((await env.getPackage(parsePackageName(PKG))).getVersionId()).toBe(
         "1.0.0",
      );
      const versionFolders = fs.readdirSync(packageFolder());
      expect(versionFolders.length).toBe(1);

      // Watched, on a plain restart: the source is served, live.
      env = await boot(true);
      const live = await env.getPackage(parsePackageName(PKG));
      expect(live.getVersionId()).toBeUndefined();
      expect(live.getPackagePath()).toBe(source);
      fs.writeFileSync(
         path.join(source, "extra.malloy"),
         'source: s2 is duckdb.sql("SELECT 2 as n")\n',
      );
      expect(
         (await env.getPackage(parsePackageName(PKG), true)).getModelPaths(),
      ).toContain("extra.malloy");
      // Its published version is kept, untouched.
      expect(fs.readdirSync(packageFolder())).toEqual(versionFolders);
      expect(
         (await env.getVersionService()!.versionRecords(PKG)).versions.map(
            (v) => v.versionId,
         ),
      ).toEqual(["1.0.0"]);

      // Unwatched again: the version serves again.
      env = await boot(false);
      expect((await env.getPackage(parsePackageName(PKG))).getVersionId()).toBe(
         "1.0.0",
      );
   }, 60_000);

   it("publishes a package only a watched boot served as its version, on a later boot that does not watch", async () => {
      let env = await boot(true);
      await env.getPackage(parsePackageName(PKG));
      expect(present(packageFolder())).toBe(false);

      env = await boot(false);
      const pkg = await env.getPackage(parsePackageName(PKG));
      expect(pkg.getVersionId()).toBe("1.0.0");
      expect(env.isLive(PKG)).toBe(false);

      // Watched again: the source, with the version kept.
      env = await boot(true);
      expect(
         (await env.getPackage(parsePackageName(PKG))).getVersionId(),
      ).toBeUndefined();
   }, 60_000);

   it("reads no version records for a placed package on an unwatched boot", async () => {
      // Placed: an unwatched boot published it, so its folder exists.
      await boot(false);
      await closeStore();
      const reads = spyOn(VersionService.prototype, "hasVersionRecords");
      try {
         await boot(false);
         expect(reads).not.toHaveBeenCalled();
      } finally {
         reads.mockRestore();
      }
   }, 60_000);

   it("records an unreadable version record as the unplaced package's load error, and loads the environment", async () => {
      await boot(true);
      await closeStore();
      const reads = spyOn(
         VersionService.prototype,
         "hasVersionRecords",
      ).mockRejectedValue(new Error("records unreadable"));
      try {
         await boot(false, { clean: false });
         const loadErrors = (await store!.getStatus()).loadErrors ?? [];
         expect(
            loadErrors.some(
               (e) =>
                  e.package === PKG &&
                  /records unreadable/.test(e.message ?? ""),
            ),
         ).toBe(true);
      } finally {
         reads.mockRestore();
      }
   }, 60_000);

   it("lists a watched package that has versions in /status as served from its source", async () => {
      await boot(false);
      const env = await boot(true);
      await env.getPackage(parsePackageName(PKG));
      const [entry] = (await store!.getStatus()).environments ?? [];
      const live = entry?.packages?.filter(
         (p) => p.name === PKG && p.versionId === undefined,
      );
      expect(live?.length).toBe(1);
      expect(live?.[0]?.status?.serving).toBe(true);
   }, 60_000);

   it("records a load error, and serves no published version, when a watched package's source directory is gone", async () => {
      await boot(false);
      await closeStore();
      fs.renameSync(source, `${source}-moved`);
      const env = await boot(true, { clean: false });
      expect(env.isLive(PKG)).toBe(true);
      const loadErrors = (await store!.getStatus()).loadErrors ?? [];
      expect(
         loadErrors.some(
            (e) =>
               e.package === PKG && /source directory/.test(e.message ?? ""),
         ),
      ).toBe(true);
      await expect(env.getPackage(parsePackageName(PKG))).rejects.toThrow(
         /is gone/,
      );
   }, 60_000);

   it("still reads an older release's link at the package folder, on a boot that does not watch", async () => {
      await boot(true);
      await closeStore();
      linkAsAnOlderReleaseDid();

      const env = await boot(false);
      expect(env.isLive(PKG)).toBe(true);
      const pkg = await env.getPackage(parsePackageName(PKG));
      expect(pkg.getVersionId()).toBeUndefined();
      expect(fs.realpathSync(pkg.getPackagePath())).toBe(source);
      // Read, and left as it was.
      expect(fs.lstatSync(packageFolder()).isSymbolicLink()).toBe(true);
   }, 60_000);

   it("serves the source over an older release's link on a watched boot too", async () => {
      await boot(true);
      await closeStore();
      linkAsAnOlderReleaseDid();

      const env = await boot(true);
      expect(env.packageRoot(PKG)).toBe(source);
      expect(
         (await env.getPackage(parsePackageName(PKG))).getPackagePath(),
      ).toBe(source);
   }, 60_000);

   it("leaves the source directory when a watched package is deleted", async () => {
      const env = await boot(true);
      await env.getPackage(parsePackageName(PKG));
      await env.deletePackage(PKG);
      expect(env.isLive(PKG)).toBe(false);
      expect(fs.readdirSync(source).sort()).toEqual([
         "model.malloy",
         "publisher.json",
      ]);
   }, 30_000);

   it("deletes a watched package that has published versions as a versioned one goes: every version, with its cleanup, and leaves the source", async () => {
      await boot(false);
      const env = await boot(true);
      await env.getPackage(parsePackageName(PKG));
      const deleted: string[] = [];
      const previous = (
         env as unknown as {
            versionDeletedHook: ((p: string, v: string) => void) | null;
         }
      ).versionDeletedHook;
      env.setVersionDeletedHook((packageName, versionId) => {
         deleted.push(`${packageName}@${versionId}`);
         previous?.(packageName, versionId);
      });
      await env.deletePackage(PKG, {
         removeRecords: () => store!.deletePackageFromDatabase(ENV, PKG),
      });
      // Each deleted version's builds are stopped and its tables reclaimed.
      expect(deleted).toEqual([`${PKG}@1.0.0`]);
      expect(
         (await env.getVersionService()!.versionRecords(PKG)).versions,
      ).toEqual([]);
      expect(env.getVersionService()!.cache.loadedVersionsOf(PKG)).toEqual([]);
      expect(present(packageFolder())).toBe(false);
      expect((await env.listPackages()).map((p) => p.name)).toEqual([]);
      expect(env.isLive(PKG)).toBe(false);
      expect(fs.readdirSync(source).sort()).toEqual([
         "model.malloy",
         "publisher.json",
      ]);
   }, 60_000);

   it("keeps a watched package listed and served from its source when its last version is deleted", async () => {
      await boot(false);
      const env = await boot(true);
      await env.getPackage(parsePackageName(PKG));
      const result = await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      expect(result.packageRemoved).toBe(false);
      expect(
         (await env.getVersionService()!.versionRecords(PKG)).versions,
      ).toEqual([]);
      expect((await env.listPackages()).map((p) => p.name)).toEqual([PKG]);
      expect(
         (await env.getPackage(parsePackageName(PKG))).getPackagePath(),
      ).toBe(source);
      // And on the next boot too: its row stayed.
      const again = await boot(true);
      expect((await again.listPackages()).map((p) => p.name)).toEqual([PKG]);
   }, 60_000);

   it("refuses an install over a watched package, which serves its source", async () => {
      const env = await boot(true);
      await env.getPackage(parsePackageName(PKG));
      await expect(
         env.installPackage(PKG, async () => undefined),
      ).rejects.toThrow(/is watched/);
   }, 30_000);
});
