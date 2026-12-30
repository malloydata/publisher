// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it, spyOn, type Mock } from "bun:test";
import * as crypto from "crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { EnvironmentStore } from "./environment_store";
import { parseEnvironmentName } from "../core/identity";
import { VersionService } from "../versions/version_service";
import { VersionStore } from "../versions/version_store";
import { EnvironmentRepository } from "../../storage/duckdb/EnvironmentRepository";
import { PackageRepository } from "../../storage/duckdb/PackageRepository";
import { StorageManager } from "../../storage/StorageManager";
import { VersionRepository } from "../../storage/duckdb/VersionRepository";
import { failFlushOf, recordFlushes } from "../../test_helpers/flushes";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";

/**
 * The crash windows of ordinary writes must not read, at the next boot, as a
 * store that lost rows (#2345): since 0.27.0 that refuses the boot, so a
 * write that leaves a package folder no row names after a crash or a failed
 * remove would turn into a boot that never succeeds. Each case cuts a write
 * at its window (a failed step stands in for the crash), stops the store
 * cleanly, which is the strictest open for the check (`no_wal`), and boots
 * again.
 */

const ENV = "api";
const MODEL = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;

let root: string;
let serverRoot: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;
const spies: Mock<(...args: never[]) => unknown>[] = [];

afterEach(async () => {
   restoreSpies();
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   if (root) fs.rmSync(root, { recursive: true, force: true });
});

function restoreSpies(): void {
   for (const spy of spies.splice(0)) spy.mockRestore();
}

function spy<T extends Mock<(...args: never[]) => unknown>>(mock: T): T {
   spies.push(mock);
   return mock;
}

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

async function boot(): Promise<EnvironmentStore> {
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
   return store;
}

/** A server with no configured environment. */
async function emptyBoot(): Promise<EnvironmentStore> {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "rows-missing-windows-")),
   );
   serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({ frozenConfig: false, environments: [] }),
   );
   restoreSettings = installSettings({ cwd: serverRoot }).restore;
   return boot();
}

/** {@link emptyBoot}, and the API environment `api`. */
async function firstBoot(): Promise<{
   s: EnvironmentStore;
   environment: Environment;
}> {
   const s = await emptyBoot();
   const environment = await s.addEnvironment({
      name: ENV,
      connections: [],
      packages: [],
   });
   return { s, environment };
}

/** A package source of `name` at `version`, outside the server root. */
function source(name: string, version: string): string {
   const location = path.join(root, "sources", `${name}-${version}`);
   writePackageFiles(
      location,
      { "model.malloy": MODEL },
      { manifest: { name, version } },
   );
   return location;
}

async function publish(
   environment: Environment,
   name: string,
   version: string,
): Promise<void> {
   const location = source(name, version);
   await environment.getVersionService()!.publish(
      name,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      { sourceLocation: location, promotion: "on-publish" },
   );
}

/**
 * Stop cleanly and boot again: the boot is not refused. `logReplayed`: it
 * opens as after a crash ({@link nextOpenReplaysTheLog}).
 */
async function expectNextBootServes(
   options: { logReplayed?: boolean } = {},
): Promise<void> {
   restoreSpies();
   await closeStore();
   if (options.logReplayed) nextOpenReplaysTheLog();
   const s = await boot();
   expect(s.storeRowsMissing).toBeUndefined();
   const status = await s.getStatus();
   expect(status.initError).toBeUndefined();
   expect(status.initialized).toBe(true);
}

const environmentDir = () => path.join(serverRoot, "publisher_data", ENV);

/**
 * The next boot opens as after a crash: a write-ahead log replayed, so the
 * rows it reads say what committed. A clean stop stands in for the crash in
 * these specs, which otherwise opens with no log (`no_wal`).
 */
function nextOpenReplaysTheLog(): void {
   spy(
      spyOn(StorageManager.prototype, "previousCloseState").mockReturnValue(
         "unclean",
      ),
   );
}

/** Stop cleanly and boot again: the boot is refused, a leftover unsettled. */
async function expectNextBootUnsettled(): Promise<EnvironmentStore> {
   restoreSpies();
   await closeStore();
   const s = await boot();
   expect(s.recoveryUnsettled).toBeDefined();
   return s;
}

/** Stop cleanly and boot again: the boot is refused for lost rows. */
async function expectNextBootRefused(): Promise<EnvironmentStore> {
   restoreSpies();
   await closeStore();
   const s = await boot();
   expect(s.storeRowsMissing).toBeDefined();
   return s;
}

describe("crash windows the next boot must not refuse (#2345)", () => {
   it("writes that all finish, then a clean stop, leave no marker of any kind", async () => {
      const { s, environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      await publish(environment, "orders", "1.0.0");
      await environment.deletePackage("orders", {
         removeRecords: () => s.deletePackageFromDatabase(ENV, "orders"),
      });
      await s.addEnvironment({
         name: "created",
         connections: [],
         packages: [{ name: "kept", location: source("kept", "1.0.0") }],
      });
      await s.addEnvironment({
         name: "gone",
         connections: [],
         packages: [{ name: "lost", location: source("lost", "1.0.0") }],
      });
      await s.deleteEnvironment("gone");

      // A normal stop: what it left, before any boot's cleanup reads it.
      restoreSpies();
      await closeStore();
      const data = path.join(serverRoot, "publisher_data");
      const leftovers = (dir: string) =>
         fs.existsSync(dir) ? fs.readdirSync(dir) : [];
      for (const environmentName of [ENV, "created"]) {
         expect(
            leftovers(path.join(data, environmentName, ".staging", ".placing")),
         ).toEqual([]);
         expect(
            leftovers(
               path.join(data, environmentName, ".staging", ".deleting"),
            ),
         ).toEqual([]);
      }
      expect(leftovers(path.join(data, ".creating"))).toEqual([]);
      expect(leftovers(path.join(data, ".deleting"))).toEqual([]);

      // Then a normal boot, which refuses nothing.
      const again = await boot();
      expect(again.storeRowsMissing).toBeUndefined();
      expect(again.recoveryUnsettled).toBeUndefined();
      expect((await again.getStatus()).initialized).toBe(true);
      expect(
         fs.existsSync(path.join(data, "created", "kept", "publisher.json")),
      ).toBe(true);
   }, 60_000);

   it("a package delete cut after its rows went, with two versions", async () => {
      const { s, environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      await publish(environment, "sales", "2.0.0");
      // The crash: nothing after the rows' delete removes a folder.
      spy(
         spyOn(VersionStore.prototype, "removePackage").mockResolvedValue(
            undefined,
         ),
      );
      const rm = fs.promises.rm;
      spy(
         spyOn(fs.promises, "rm").mockImplementation((async (
            target: fs.PathLike,
            options?: fs.RmOptions,
         ) => {
            if (String(target).includes(`${path.sep}.retired${path.sep}`)) {
               return;
            }
            return rm(target, options);
         }) as typeof fs.promises.rm),
      );
      await environment.deletePackage("sales", {
         removeRecords: () => s.deletePackageFromDatabase(ENV, "sales"),
      });
      // Let the deferred remove run (and do nothing) before the stop.
      await new Promise((resolve) => setImmediate(resolve));

      await expectNextBootServes();
      expect(fs.existsSync(path.join(environmentDir(), "sales"))).toBe(false);
   }, 60_000);

   it("two first publishes cut before their rows' transaction began", async () => {
      const { environment } = await firstBoot();
      // The crash: no commit, and no rollback removes the placements.
      spy(
         spyOn(VersionStore.prototype, "markCommitting").mockRejectedValue(
            new Error("the process died here"),
         ),
      );
      spy(spyOn(VersionStore.prototype, "remove").mockResolvedValue(undefined));
      for (const name of ["sales", "orders"]) {
         await expect(publish(environment, name, "1.0.0")).rejects.toThrow(
            "the process died here",
         );
         expect(fs.existsSync(path.join(environmentDir(), name, "1.0.0"))).toBe(
            true,
         );
      }

      await expectNextBootServes();
      // The boot's cleanup removed the placements no row names.
      expect(fs.existsSync(path.join(environmentDir(), "sales", "1.0.0"))).toBe(
         false,
      );
   }, 60_000);

   it("two first publishes cut before their commit, then a boot cut before its cleanup", async () => {
      const { environment } = await firstBoot();
      spy(
         spyOn(VersionStore.prototype, "markCommitting").mockRejectedValue(
            new Error("the process died here"),
         ),
      );
      spy(spyOn(VersionStore.prototype, "remove").mockResolvedValue(undefined));
      for (const name of ["sales", "orders"]) {
         await expect(publish(environment, name, "1.0.0")).rejects.toThrow(
            "the process died here",
         );
      }
      restoreSpies();
      await closeStore();

      // The first boot is cut after its sweep of `.staging/`, before the
      // cleanup that removes the placements.
      spy(
         spyOn(VersionStore.prototype, "cleanup").mockRejectedValue(
            new Error("the process died here"),
         ),
      );
      const first = await boot();
      expect(first.storeRowsMissing).toBeUndefined();
      const markers = path.join(environmentDir(), ".staging", ".placing");
      expect(fs.readdirSync(markers).sort()).toEqual(["orders", "sales"]);

      // The second still tells the placements from lost rows, and removes them.
      await expectNextBootServes();
      for (const name of ["sales", "orders"]) {
         expect(fs.existsSync(path.join(environmentDir(), name, "1.0.0"))).toBe(
            false,
         );
      }
      expect(fs.existsSync(markers)).toBe(false);
   }, 60_000);

   it("a placement's marker stays while the boot could not remove its folder", async () => {
      const { environment } = await firstBoot();
      spy(
         spyOn(VersionStore.prototype, "markCommitting").mockRejectedValue(
            new Error("the process died here"),
         ),
      );
      spy(spyOn(VersionStore.prototype, "remove").mockResolvedValue(undefined));
      await expect(publish(environment, "sales", "1.0.0")).rejects.toThrow(
         "the process died here",
      );
      restoreSpies();
      await closeStore();

      // The boot's cleanup cannot remove the placement's folder.
      const sales = path.join(environmentDir(), "sales");
      const rm = fs.promises.rm;
      spy(
         spyOn(fs.promises, "rm").mockImplementation((async (
            target: fs.PathLike,
            options?: fs.RmOptions,
         ) => {
            if (String(target).startsWith(sales)) return;
            return rm(target, options);
         }) as typeof fs.promises.rm),
      );
      // Nor move it aside, which removePackage tries first.
      const rename = fs.promises.rename;
      spy(
         spyOn(fs.promises, "rename").mockImplementation((async (
            from: fs.PathLike,
            to: fs.PathLike,
         ) => {
            if (String(from) === sales) {
               throw Object.assign(new Error("busy"), { code: "EBUSY" });
            }
            return rename(from, to);
         }) as typeof fs.promises.rename),
      );
      const first = await boot();
      expect(first.storeRowsMissing).toBeUndefined();
      expect(fs.existsSync(path.join(sales, "1.0.0"))).toBe(true);
      // So its marker is kept: the folder is not settled.
      const marker = path.join(
         environmentDir(),
         ".staging",
         ".placing",
         "sales",
         "1.0.0",
      );
      expect(fs.existsSync(marker)).toBe(true);

      // The next boot, which can, removes both.
      await expectNextBootServes();
      expect(fs.existsSync(path.join(sales, "1.0.0"))).toBe(false);
      expect(fs.existsSync(marker)).toBe(false);
   }, 60_000);

   it("two first publishes cut in their rows' transaction, the log replayed, are removed", async () => {
      const { environment } = await firstBoot();
      // The crash: inside the transaction, and no rollback runs.
      spy(
         spyOn(VersionRepository.prototype, "commitPublish").mockRejectedValue(
            new Error("the process died here"),
         ),
      );
      spy(spyOn(VersionStore.prototype, "remove").mockResolvedValue(undefined));
      for (const name of ["sales", "orders"]) {
         await expect(publish(environment, name, "1.0.0")).rejects.toThrow(
            "the process died here",
         );
      }
      restoreSpies();
      await closeStore();
      nextOpenReplaysTheLog();
      const s = await boot();
      expect(s.storeRowsMissing).toBeUndefined();
      // The replayed rows say neither committed: their folders go.
      expect(fs.existsSync(path.join(environmentDir(), "sales", "1.0.0"))).toBe(
         false,
      );
      expect(
         fs.existsSync(path.join(environmentDir(), "orders", "1.0.0")),
      ).toBe(false);
   }, 60_000);

   it("a first publish whose committed rows the log took with it is refused, its folder kept", async () => {
      const { s, environment } = await firstBoot();
      // The crash: after the commit, before its marker was settled.
      spy(spyOn(VersionStore.prototype, "settle").mockResolvedValue(undefined));
      await publish(environment, "sales", "1.0.0");
      // A restore of publisher.db without its log loses the commit.
      await s.deletePackageFromDatabase(ENV, "sales");

      const again = await expectNextBootUnsettled();
      expect(
         again.recoveryUnsettled?.leftovers.map((l) => [l.kind, l.path]),
      ).toEqual([
         [
            "committing marker",
            path.join(
               "publisher_data",
               ENV,
               ".staging",
               ".placing",
               "sales",
               "1.0.0",
            ),
         ],
      ]);
      expect(
         fs.existsSync(
            path.join(environmentDir(), "sales", "1.0.0", "publisher.json"),
         ),
      ).toBe(true);
   }, 60_000);

   it("a further version whose committed row the log took with it is refused, its folder kept", async () => {
      const { s, environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      spy(spyOn(VersionStore.prototype, "settle").mockResolvedValue(undefined));
      await publish(environment, "sales", "2.0.0");
      // A restore of publisher.db without its log loses the second commit.
      await (
         s as unknown as {
            storageManager: {
               getDuckDbConnection(): {
                  run(sql: string, params?: unknown[]): Promise<unknown>;
               };
            };
         }
      ).storageManager
         .getDuckDbConnection()
         .run("DELETE FROM versions WHERE dir_name = ?", ["2.0.0"]);

      await expectNextBootUnsettled();
      expect(
         fs.existsSync(
            path.join(environmentDir(), "sales", "2.0.0", "publisher.json"),
         ),
      ).toBe(true);
   }, 60_000);

   it("an environment create whose row write failed, after its packages were mounted", async () => {
      const s = await emptyBoot();
      spy(
         spyOn(
            EnvironmentRepository.prototype,
            "createEnvironment",
         ).mockRejectedValue(new Error("the process died here")),
      );
      await expect(
         s.addEnvironment({
            name: ENV,
            connections: [],
            packages: [{ name: "sales", location: source("sales", "1.0.0") }],
         }),
      ).rejects.toThrow("the process died here");
      expect(fs.existsSync(path.join(environmentDir(), "sales"))).toBe(false);

      await expectNextBootServes();
   }, 60_000);

   it("an environment create cut after its packages were mounted, before its row", async () => {
      const s = await emptyBoot();
      // The crash: the row write never returns, and nothing cleans up.
      let cut = false;
      spy(
         spyOn(
            EnvironmentRepository.prototype,
            "createEnvironment",
         ).mockImplementation(() => {
            cut = true;
            return new Promise(() => {});
         }),
      );
      void s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [{ name: "sales", location: source("sales", "1.0.0") }],
      });
      // Until its mount is on disk, wherever it is.
      const mounted = () =>
         fs.existsSync(path.join(environmentDir(), "sales")) ||
         fs
            .readdirSync(path.join(serverRoot, "publisher_data"), {
               recursive: true,
            })
            .some((entry) => String(entry).endsWith("model.malloy"));
      // And until the create reaches the cut, so the reboot below cannot
      // overtake it.
      for (let i = 0; i < 200 && !(mounted() && cut); i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(mounted()).toBe(true);
      expect(cut).toBe(true);

      // A crash leaves the log, whose rows say the row never committed.
      restoreSpies();
      await closeStore();
      nextOpenReplaysTheLog();
      const again = await boot();
      expect(again.recoveryUnsettled).toBeUndefined();
      expect((await again.getStatus()).initialized).toBe(true);
      expect(
         fs.existsSync(path.join(serverRoot, "publisher_data", ".creating")),
      ).toBe(false);
   }, 60_000);

   it("a boot refused for lost rows settles nothing first", async () => {
      const { s, environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      await publish(environment, "sales", "2.0.0");
      // The store loses the package's rows.
      await s.deletePackageFromDatabase(ENV, "sales");
      // And a committed environment delete left its folder aside.
      const aside = path.join(
         serverRoot,
         "publisher_data",
         ".deleting",
         `other-${crypto.randomUUID()}`,
      );
      fs.mkdirSync(aside, { recursive: true });
      fs.writeFileSync(path.join(aside, ".delete-committed"), "");

      await expectNextBootRefused();
      expect(fs.existsSync(aside)).toBe(true);
   }, 60_000);

   it("an environment create cut at its row, opened with no log, is refused before anything is settled", async () => {
      const s = await emptyBoot();
      // The crash: the row write never returns.
      let cut = false;
      spy(
         spyOn(
            EnvironmentRepository.prototype,
            "createEnvironment",
         ).mockImplementation(() => {
            cut = true;
            return new Promise(() => {});
         }),
      );
      void s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [{ name: "sales", location: source("sales", "1.0.0") }],
      });
      for (let i = 0; i < 200 && !cut; i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(cut).toBe(true);
      // And an environment delete cut before its row went.
      const creating = path.join(serverRoot, "publisher_data", ".creating");
      const deleting = path.join(serverRoot, "publisher_data", ".deleting");
      fs.mkdirSync(path.join(deleting, `other-${crypto.randomUUID()}`), {
         recursive: true,
      });
      const before = [fs.readdirSync(creating), fs.readdirSync(deleting)];

      restoreSpies();
      await closeStore();
      const again = await boot();
      // The row may be one a store with no log lost: refused, and neither
      // the create's stage nor the delete's folder was settled.
      expect(again.recoveryUnsettled).toBeDefined();
      expect([fs.readdirSync(creating), fs.readdirSync(deleting)]).toEqual(
         before,
      );
      expect(
         fs.existsSync(
            path.join(creating, before[0]![0]!, "sales", "publisher.json"),
         ),
      ).toBe(true);
   }, 60_000);

   async function environmentWithPackage(): Promise<EnvironmentStore> {
      const s = await emptyBoot();
      await s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [{ name: "sales", location: source("sales", "1.0.0") }],
      });
      expect(fs.existsSync(path.join(environmentDir(), "sales"))).toBe(true);
      return s;
   }

   it("an environment delete whose folder remove failed after its row went", async () => {
      const s = await environmentWithPackage();
      // The crash, or a failed remove: the folder is never removed.
      spy(
         spyOn(fs.promises, "rm").mockImplementation(
            (async () => {}) as typeof fs.promises.rm,
         ),
      );
      await s.deleteEnvironment(ENV);

      await expectNextBootServes();
      expect(fs.existsSync(environmentDir())).toBe(false);
   }, 60_000);

   it("an environment delete cut before its row went is put back at boot", async () => {
      const s = await environmentWithPackage();
      // The crash: the row's delete never returns.
      let cut!: () => void;
      const reached = new Promise<void>((resolve) => (cut = resolve));
      spy(
         spyOn(s, "deleteEnvironmentFromDatabase").mockImplementation(() => {
            cut();
            return new Promise(() => {});
         }),
      );
      // The folder is gone before the rename's promise settles, as on
      // Windows, where the completion can come a timer later (#2926). The
      // cut is the row's delete being reached, not the folder going: a
      // stop between the two let the delete reach the real row delete,
      // its spy restored, on a closed store.
      const rename = fs.promises.rename;
      spy(
         spyOn(fs.promises, "rename").mockImplementation((async (
            from: fs.PathLike,
            to: fs.PathLike,
         ) => {
            await rename(from, to);
            await new Promise((resolve) => setTimeout(resolve, 50));
         }) as typeof fs.promises.rename),
      );
      void s.deleteEnvironment(ENV);
      await reached;
      expect(fs.existsSync(environmentDir())).toBe(false);

      await expectNextBootServes();
      // Its row was never deleted, so it is back. Its package is not: an
      // environment delete deletes each package first, row and folder,
      // committed one by one and failing closed (SD-F7, #2688), before its
      // own folder goes aside, so no package row is left without a folder.
      expect(fs.existsSync(environmentDir())).toBe(true);
      expect(fs.existsSync(path.join(environmentDir(), "sales"))).toBe(false);
      expect(
         store!.getLoadedEnvironments().map((e) => e.getEnvironmentName()),
      ).toContain(ENV);
   }, 60_000);

   it("a package delete that further versions' publishes raced, cut after its rows went", async () => {
      const { s, environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      const place = spy(spyOn(VersionStore.prototype, "place"));
      // The delete stops between moving the folder aside and its rows'
      // delete, until the publishes below have had their chance to place.
      let release!: () => void;
      const released = new Promise<void>((resolve) => (release = resolve));
      let entered = false;
      // The crash: after the rows' delete, nothing else of the delete runs.
      // Its next step is this read, which only the delete makes then.
      let cut = false;
      const refresh = (
         Environment.prototype as unknown as {
            refreshStatusVersions(name: string): Promise<void>;
         }
      ).refreshStatusVersions;
      spy(
         spyOn(
            Environment.prototype as unknown as {
               refreshStatusVersions(name: string): Promise<void>;
            },
            "refreshStatusVersions",
         ).mockImplementation(function (this: unknown, name: string) {
            if (cut) {
               cut = false;
               return Promise.reject(new Error("the process died here"));
            }
            return refresh.call(this, name);
         }),
      );
      const deleting = environment.deletePackage("sales", {
         removeRecords: async () => {
            entered = true;
            await released;
            const removed = await s.deletePackageFromDatabase(ENV, "sales");
            cut = true;
            return removed;
         },
      });
      for (let i = 0; i < 200 && !entered; i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(entered).toBe(true);
      // Further versions publish without the package's lock.
      const publishing = ["2.0.0", "3.0.0"].map((version) =>
         publish(environment, "sales", version).then(
            () => "published",
            () => "refused",
         ),
      );
      // Until both have settled, which they can only by placing and
      // committing in the window; or long enough that they would have.
      let settled = 0;
      for (const p of publishing) void p.then(() => settled++);
      for (let i = 0; i < 200 && settled < 2; i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      // Neither was placed while the delete held the folder aside.
      expect(
         place.mock.calls.filter(([staged]) =>
            ["2.0.0", "3.0.0"].includes(
               (staged as { dirName: string }).dirName,
            ),
         ),
      ).toEqual([]);
      release();
      await expect(deleting).rejects.toThrow("the process died here");
      // So neither committed under a package its delete then took away.
      expect(await Promise.all(publishing)).toEqual(["refused", "refused"]);

      await expectNextBootServes();
      expect(fs.existsSync(path.join(environmentDir(), "sales", "2.0.0"))).toBe(
         false,
      );
   }, 60_000);

   it("a package delete whose rows' delete failed puts the folder back", async () => {
      const { environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      await expect(
         environment.deletePackage("sales", {
            removeRecords: () =>
               Promise.reject(new Error("the store did not answer")),
         }),
      ).rejects.toThrow("the store did not answer");
      expect(fs.existsSync(path.join(environmentDir(), "sales", "1.0.0"))).toBe(
         true,
      );

      await expectNextBootServes();
      expect(fs.existsSync(path.join(environmentDir(), "sales", "1.0.0"))).toBe(
         true,
      );
   }, 60_000);

   it("each record a boot reads is on disk, with its folder, before the transaction it guards", async () => {
      const { s, environment } = await firstBoot();
      // What reached the disk, and when each transaction began.
      const events: string[] = [];
      const open = fs.promises.open;
      spy(
         spyOn(fs.promises, "open").mockImplementation((async (
            target: fs.PathLike,
            ...rest: unknown[]
         ) => {
            const handle = await (
               open as (...args: unknown[]) => Promise<fs.promises.FileHandle>
            )(target, ...rest);
            const sync = handle.sync.bind(handle);
            handle.sync = async () => {
               await sync();
               events.push(`sync ${String(target)}`);
            };
            return handle;
         }) as typeof fs.promises.open),
      );
      const commitPublish = VersionRepository.prototype.commitPublish;
      spy(
         spyOn(VersionRepository.prototype, "commitPublish").mockImplementation(
            function (this: VersionRepository, ...args) {
               events.push("publish transaction");
               return commitPublish.apply(this, args);
            },
         ),
      );
      const createEnvironment =
         EnvironmentRepository.prototype.createEnvironment;
      spy(
         spyOn(
            EnvironmentRepository.prototype,
            "createEnvironment",
         ).mockImplementation(function (this: EnvironmentRepository, ...args) {
            events.push("create transaction");
            return createEnvironment.apply(this, args);
         }),
      );

      await publish(environment, "sales", "1.0.0");
      await s.addEnvironment({
         name: "created",
         connections: [],
         packages: [{ name: "kept", location: source("kept", "1.0.0") }],
      });
      await environment.deletePackage("sales", {
         removeRecords: () => {
            events.push("delete transaction");
            return s.deletePackageFromDatabase(ENV, "sales");
         },
      });

      const data = path.join(serverRoot, "publisher_data");
      const synced = (predicate: (target: string) => boolean) =>
         events.findIndex(
            (e) => e.startsWith("sync ") && predicate(e.slice("sync ".length)),
         );
      const before = (record: number, folder: number, transaction: string) => {
         expect(record).toBeGreaterThanOrEqual(0);
         expect(record).toBeLessThan(events.indexOf(transaction));
         // syncDirectory skips a folder on Windows, which cannot open one.
         if (process.platform === "win32") return;
         expect(folder).toBeGreaterThan(record);
         expect(folder).toBeLessThan(events.indexOf(transaction));
      };
      // The placing marker, then the committing one: each its file, then its
      // folder.
      const placing = path.join(data, ENV, ".staging", ".placing", "sales");
      const markers = events
         .slice(0, events.indexOf("publish transaction"))
         .filter((e) => e.startsWith(`sync ${placing}`))
         .map((e) => (e.endsWith(".tmp") ? "file" : "folder"));
      expect(markers).toEqual(
         process.platform === "win32"
            ? ["file", "file"]
            : ["file", "folder", "file", "folder"],
      );
      // The version's files, flushed where they were staged, then the
      // folders that name it.
      for (const file of ["publisher.json", "model.malloy"]) {
         before(
            synced(
               (t) =>
                  path.basename(t) === file &&
                  path.dirname(path.dirname(t)) ===
                     path.join(data, ENV, ".staging"),
            ),
            synced((t) => t === path.join(data, ENV, "sales")),
            "publish transaction",
         );
      }
      // The create's record, then its stage, which was flushed once before
      // with the packages in it.
      const creating = path.join(data, ".creating");
      before(
         synced(
            (t) =>
               path.dirname(path.dirname(t)) === creating &&
               path.basename(t).startsWith("..create.json."),
         ),
         events.findLastIndex(
            (e) =>
               e.startsWith("sync ") &&
               path.dirname(e.slice("sync ".length)) === creating,
         ),
         "create transaction",
      );
      // The package delete's intent, then its folder.
      const deleting = path.join(data, ENV, ".staging", ".deleting");
      before(
         synced((t) => path.dirname(t) === deleting && t.endsWith(".tmp")),
         synced((t) => t === deleting),
         "delete transaction",
      );
   }, 60_000);

   it.skipIf(process.platform === "win32")(
      "a first boot puts publisher_data on disk in the server root",
      async () => {
         const flushed: string[] = [];
         spy(recordFlushes((p) => flushed.push(p)));
         await emptyBoot();
         const data = path.join(serverRoot, "publisher_data");
         expect(flushed.slice(0, 2)).toEqual([data, serverRoot]);
      },
      60_000,
   );

   it.skipIf(process.platform === "win32")(
      "a first boot that cannot flush publisher_data fails naming it, and the next one flushes it",
      async () => {
         spy(failFlushOf((p) => path.basename(p) === "publisher_data", "EIO"));
         const s = await emptyBoot();
         const data = path.join(serverRoot, "publisher_data");
         expect((await s.getStatus()).initError).toContain(data);
         expect(fs.existsSync(data)).toBe(false);

         restoreSpies();
         await closeStore();
         const flushed: string[] = [];
         spy(recordFlushes((p) => flushed.push(p)));
         const again = await boot();
         expect((await again.getStatus()).initError).toBeUndefined();
         expect(flushed.slice(0, 2)).toEqual([data, serverRoot]);
      },
      60_000,
   );

   /** The flushes, and each rename that puts `sales` in place, in order. */
   function recordPlacing(): string[] {
      const events: string[] = [];
      spy(recordFlushes((p) => events.push(p)));
      const rename = fs.promises.rename;
      spy(
         spyOn(fs.promises, "rename").mockImplementation((async (
            from: fs.PathLike,
            to: fs.PathLike,
         ) => {
            await rename(from, to);
            if (String(to) === path.join(environmentDir(), "sales")) {
               events.push("placed");
            }
         }) as typeof fs.promises.rename),
      );
      return events;
   }

   it("a package created with its environment is on disk before the create's record, and its folder before the stage goes (#3203)", async () => {
      const s = await emptyBoot();
      const events = recordPlacing();
      await s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [{ name: "sales", location: source("sales", "1.0.0") }],
      });
      const at = (name: string) =>
         events.findIndex((p) => path.basename(p).startsWith(name));
      const record = at("..create.json.");
      expect(record).toBeGreaterThan(-1);
      for (const file of ["model.malloy", "publisher.json"]) {
         expect(at(file)).toBeGreaterThan(-1);
         expect(at(file)).toBeLessThan(record);
      }
      if (process.platform !== "win32") {
         expect(events[events.indexOf("placed") + 1]).toBe(environmentDir());
      }
   }, 60_000);

   it("a package reloaded from its location is on disk before it is put in place, its publisher.json included (#3203)", async () => {
      const s = await environmentWithPackage();
      const environment = await s.getEnvironment(parseEnvironmentName(ENV));
      const location = source("sales", "1.0.0");
      const events = recordPlacing();
      await environment.installPackage(
         "sales",
         (stagingPath) =>
            fs.promises.cp(location, stagingPath, { recursive: true }),
         { update: { location, description: "changed" } },
      );
      const placed = events.indexOf("placed");
      const before = events.slice(0, placed).map((p) => path.basename(p));
      expect(before).toContain("model.malloy");
      expect(before).toContain("publisher.json");
      const after = events.slice(placed + 1);
      if (process.platform !== "win32") {
         expect(after[0]).toBe(environmentDir());
      }
      // The description is written into it once it is in place.
      expect(
         after.some((p) => path.basename(p).startsWith(".publisher.json.")),
      ).toBe(true);
   }, 60_000);

   it("a create or a reload whose files cannot be flushed changes nothing (#3203)", async () => {
      const unflushed = (p: string) => path.basename(p) === "model.malloy";
      const s = await emptyBoot();
      const location = source("sales", "1.0.0");
      const create = () =>
         s.addEnvironment({
            name: ENV,
            connections: [],
            packages: [{ name: "sales", location }],
         });
      spy(failFlushOf(unflushed, "EIO"));
      await expect(create()).rejects.toMatchObject({ code: "EIO" });
      const data = path.join(serverRoot, "publisher_data");
      expect(fs.readdirSync(path.join(data, ".creating"))).toEqual([]);
      expect(s.getLoadedEnvironments()).toEqual([]);
      restoreSpies();

      const environment = await create();
      spy(failFlushOf(unflushed, "EIO"));
      await expect(
         environment.installPackage("sales", async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
            fs.writeFileSync(path.join(stagingPath, "new.csv"), "a\n1\n");
         }),
      ).rejects.toMatchObject({ code: "EIO" });
      const placed = path.join(environmentDir(), "sales");
      expect(fs.existsSync(path.join(placed, "model.malloy"))).toBe(true);
      expect(fs.existsSync(path.join(placed, "new.csv"))).toBe(false);
      expect(fs.readdirSync(path.join(environmentDir(), ".staging"))).toEqual(
         [],
      );

      await expectNextBootServes();
   }, 60_000);

   it("a publish whose files cannot be flushed commits nothing, and the next one succeeds", async () => {
      const { environment } = await firstBoot();
      const service = environment.getVersionService()!;
      // At each point a flush can fail: a staged file, then the folder the
      // placed version is in (Windows flushes no folder).
      const points = [
         (p: string) => path.basename(p) === "model.malloy",
         ...(process.platform === "win32"
            ? []
            : [(p: string) => p === path.join(environmentDir(), "sales")]),
      ];
      for (const fails of points) {
         spy(failFlushOf(fails, "EIO"));
         await expect(
            publish(environment, "sales", "1.0.0"),
         ).rejects.toMatchObject({ code: "EIO" });
         restoreSpies();
         expect((await service.listVersions("sales")).versions).toEqual([]);
         expect(
            fs.existsSync(path.join(environmentDir(), "sales", "1.0.0")),
         ).toBe(false);
      }

      await publish(environment, "sales", "1.0.0");
      expect((await service.listVersions("sales")).versions).toHaveLength(1);
      await expectNextBootServes();
   }, 60_000);

   it("a finished create's stage left behind, its environment deleted since, does not refuse a clean boot", async () => {
      const s = await emptyBoot();
      // The create finishes, but its stage cannot be removed.
      const rm = fs.promises.rm;
      spy(
         spyOn(fs.promises, "rm").mockImplementation((async (
            target: fs.PathLike,
            options?: fs.RmOptions,
         ) => {
            if (String(target).includes(`${path.sep}.creating${path.sep}`)) {
               return;
            }
            return rm(target, options);
         }) as typeof fs.promises.rm),
      );
      await s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [{ name: "sales", location: source("sales", "1.0.0") }],
      });
      restoreSpies();
      const creating = path.join(serverRoot, "publisher_data", ".creating");
      expect(fs.readdirSync(creating)).toHaveLength(1);
      // Then the environment is deleted.
      await s.deleteEnvironment(ENV);

      // A clean stop and a clean boot: no log, and nothing refused.
      await expectNextBootServes();
      expect(store!.recoveryUnsettled).toBeUndefined();
      expect(fs.existsSync(creating) ? fs.readdirSync(creating) : []).toEqual(
         [],
      );
   }, 60_000);

   it("a create that fails after its row committed keeps its stage for the next boot", async () => {
      const s = await emptyBoot();
      // The row commits; binding its version registry then fails.
      spy(
         spyOn(
            s as unknown as {
               bindVersionRegistry(...args: unknown[]): Promise<void>;
            },
            "bindVersionRegistry",
         ).mockRejectedValue(new Error("the registry did not bind")),
      );
      await expect(
         s.addEnvironment({
            name: ENV,
            connections: [],
            packages: [{ name: "sales", location: source("sales", "1.0.0") }],
         }),
      ).rejects.toThrow("the registry did not bind");
      const creating = path.join(serverRoot, "publisher_data", ".creating");
      expect(fs.readdirSync(creating)).toHaveLength(1);

      await expectNextBootServes();
      // Its row is there, so the boot moves its package in and lists it.
      const listed = (
         await (
            await store!.getEnvironment(parseEnvironmentName(ENV))
         ).listPackages()
      ).map((p) => p.name);
      expect(listed).toEqual(["sales"]);
   }, 60_000);

   it("a create's stage beside a row, with no record, is refused, its stage kept", async () => {
      const s = await emptyBoot();
      // The crash: the move out of `.creating/` never returns.
      const rename = fs.promises.rename;
      spy(
         spyOn(fs.promises, "rename").mockImplementation((async (
            from: fs.PathLike,
            to: fs.PathLike,
         ) =>
            String(from).includes(`${path.sep}.creating${path.sep}`) &&
            !path.basename(String(from)).startsWith(".")
               ? new Promise(() => {})
               : rename(from, to)) as typeof fs.promises.rename),
      );
      void s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [{ name: "sales", location: source("sales", "1.0.0") }],
      });
      const creating = path.join(serverRoot, "publisher_data", ".creating");
      const record = () =>
         fs.existsSync(creating)
            ? fs
                 .readdirSync(creating)
                 .map((e) => path.join(creating, e, ".create.json"))
                 .find((f) => fs.existsSync(f))
            : undefined;
      for (let i = 0; i < 300 && !record(); i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      // Until the row is in, too.
      const row = async () =>
         (await (
            s as unknown as {
               storageManager: {
                  getRepository(): {
                     getEnvironmentByName(name: string): Promise<unknown>;
                  };
               };
            }
         ).storageManager
            .getRepository()
            .getEnvironmentByName(ENV)) !== null;
      for (let i = 0; i < 300 && !(await row()); i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(await row()).toBe(true);
      const found = record();
      expect(found).toBeDefined();
      // The record is gone (it never reached the disk), the row is not.
      fs.rmSync(found!);

      restoreSpies();
      await closeStore();
      nextOpenReplaysTheLog();
      const again = await boot();
      expect(again.recoveryUnsettled?.leftovers.map((l) => l.kind)).toEqual([
         "create record",
      ]);
      expect(
         fs.existsSync(
            path.join(path.dirname(found!), "sales", "publisher.json"),
         ),
      ).toBe(true);
   }, 60_000);

   it("a package delete cut before its rows went, its intent torn, is refused, its folder kept", async () => {
      const { environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      // The crash: the rows' delete never returns.
      void environment.deletePackage("sales", {
         removeRecords: () => new Promise(() => {}),
      });
      const versionDir = path.join(environmentDir(), "sales", "1.0.0");
      for (let i = 0; i < 200 && fs.existsSync(versionDir); i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(fs.existsSync(versionDir)).toBe(false);
      // Its intent never reached the disk whole.
      const intent = path.join(
         environmentDir(),
         ".staging",
         ".deleting",
         "sales",
      );
      fs.writeFileSync(intent, "");
      const retired = fs.readdirSync(path.join(environmentDir(), ".retired"));
      expect(retired).toHaveLength(1);

      const again = await expectNextBootUnsettled();
      expect(
         again.recoveryUnsettled?.leftovers.map((l) => [l.kind, l.path]),
      ).toEqual([
         [
            "package delete intent",
            path.join("publisher_data", ENV, ".staging", ".deleting", "sales"),
         ],
      ]);
      // Neither the intent nor the folder it set aside was touched.
      expect(fs.existsSync(intent)).toBe(true);
      expect(
         fs.existsSync(
            path.join(
               environmentDir(),
               ".retired",
               retired[0]!,
               "1.0.0",
               "publisher.json",
            ),
         ),
      ).toBe(true);
   }, 60_000);

   it("a package delete cut before its rows went is put back at boot", async () => {
      const { environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      // The crash: the rows' delete never returns.
      void environment.deletePackage("sales", {
         removeRecords: () => new Promise(() => {}),
      });
      const versionDir = path.join(environmentDir(), "sales", "1.0.0");
      for (let i = 0; i < 200 && fs.existsSync(versionDir); i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(fs.existsSync(versionDir)).toBe(false);
      // Its location is gone, so a refetch could not bring it back.
      fs.rmSync(path.join(root, "sources"), { recursive: true, force: true });

      await expectNextBootServes();
      // Its rows were never deleted, so its folder is put back.
      expect(fs.existsSync(path.join(versionDir, "publisher.json"))).toBe(true);
   }, 60_000);

   /** A package delete cut after its rows went, before anything after them. */
   async function packageDeleteCutAfterItsRows(): Promise<string> {
      const { s, environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      spy(
         spyOn(
            Environment.prototype as unknown as {
               settledPackageDelete(name: string): Promise<void>;
            },
            "settledPackageDelete",
         ).mockResolvedValue(undefined),
      );
      const rm = fs.promises.rm;
      spy(
         spyOn(fs.promises, "rm").mockImplementation((async (
            target: fs.PathLike,
            options?: fs.RmOptions,
         ) => {
            if (String(target).includes(`${path.sep}.retired${path.sep}`)) {
               return;
            }
            return rm(target, options);
         }) as typeof fs.promises.rm),
      );
      await environment.deletePackage("sales", {
         removeRecords: () => s.deletePackageFromDatabase(ENV, "sales"),
      });
      await new Promise((resolve) => setImmediate(resolve));
      const retired = fs.readdirSync(path.join(environmentDir(), ".retired"));
      expect(retired).toHaveLength(1);
      return path.join(environmentDir(), ".retired", retired[0]!);
   }

   it("a package delete cut after its rows went, the log replayed, removes its folder", async () => {
      const retired = await packageDeleteCutAfterItsRows();
      restoreSpies();
      await closeStore();
      nextOpenReplaysTheLog();
      const s = await boot();
      expect(s.recoveryUnsettled).toBeUndefined();
      expect(fs.existsSync(retired)).toBe(false);
      expect(
         fs.existsSync(path.join(environmentDir(), ".staging", ".deleting")),
      ).toBe(false);
   }, 60_000);

   it("a package delete cut after its rows went, opened with no log, is refused, its folder kept", async () => {
      const retired = await packageDeleteCutAfterItsRows();
      restoreSpies();
      await closeStore();
      const s = await boot();
      const [leftover] = s.recoveryUnsettled?.leftovers ?? [];
      expect([leftover?.kind, leftover?.path]).toEqual([
         "package delete intent",
         path.join("publisher_data", ENV, ".staging", ".deleting", "sales"),
      ]);
      // It names the folder set aside, and the steps that settle it.
      expect(leftover?.reason).toContain(path.relative(serverRoot, retired));
      expect(leftover?.recovery).toContain("publisher.db.wal");
      expect(fs.existsSync(path.join(retired, "1.0.0", "publisher.json"))).toBe(
         true,
      );
   }, 60_000);

   it("a package delete cut before its rows went, its folder made again meanwhile, is refused", async () => {
      const { environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      // The crash: the rows' delete never returns.
      void environment.deletePackage("sales", {
         removeRecords: () => new Promise(() => {}),
      });
      const versionDir = path.join(environmentDir(), "sales", "1.0.0");
      for (let i = 0; i < 200 && fs.existsSync(versionDir); i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(fs.existsSync(versionDir)).toBe(false);
      // Something made `<pkg>/` again while the old folder was aside.
      const retired = fs.readdirSync(path.join(environmentDir(), ".retired"));
      fs.cpSync(
         path.join(environmentDir(), ".retired", retired[0]!, "1.0.0"),
         path.join(environmentDir(), "sales", "2.0.0"),
         { recursive: true },
      );

      restoreSpies();
      await closeStore();
      const s = await boot();
      expect(s.recoveryUnsettled).toBeDefined();
      // Both are kept.
      expect(
         fs.existsSync(
            path.join(environmentDir(), ".retired", retired[0]!, "1.0.0"),
         ),
      ).toBe(true);
      expect(fs.existsSync(path.join(environmentDir(), "sales", "2.0.0"))).toBe(
         true,
      );
   }, 60_000);

   it("a boot whose check cannot read the store keeps the uncommitted placements' markers", async () => {
      const { environment } = await firstBoot();
      spy(
         spyOn(VersionStore.prototype, "markCommitting").mockRejectedValue(
            new Error("the process died here"),
         ),
      );
      spy(spyOn(VersionStore.prototype, "remove").mockResolvedValue(undefined));
      for (const name of ["sales", "orders"]) {
         await expect(publish(environment, name, "1.0.0")).rejects.toThrow(
            "the process died here",
         );
      }
      const markers = path.join(environmentDir(), ".staging", ".placing");
      expect(fs.readdirSync(markers).sort()).toEqual(["orders", "sales"]);
      restoreSpies();
      await closeStore();

      // This boot's check cannot read the store: nothing is cleaned up, and
      // the markers stay for the next boot's check.
      const real = PackageRepository.prototype.listPackages;
      let failed = false;
      spy(
         spyOn(PackageRepository.prototype, "listPackages").mockImplementation(
            function (
               this: PackageRepository,
               ...args: Parameters<typeof real>
            ) {
               if (!failed) {
                  failed = true;
                  return Promise.reject(new Error("the store did not answer"));
               }
               return real.apply(this, args);
            },
         ),
      );
      const s = await boot();
      expect(failed).toBe(true);
      expect(s.storeRowsMissing).toBeUndefined();
      expect(fs.readdirSync(markers).sort()).toEqual(["orders", "sales"]);

      // And the next boot, whose check reads the store, is not refused.
      await expectNextBootServes();
   }, 60_000);

   it("an environment create's staged packages a boot could not move in are kept for the next", async () => {
      const s = await emptyBoot();
      // A staged package's move, not the create's own record.
      const fromCreating = (from: fs.PathLike) =>
         String(from).includes(`${path.sep}.creating${path.sep}`) &&
         !path.basename(String(from)).startsWith(".");
      const rename = fs.promises.rename;
      // The crash: the move out of `.creating/` never returns.
      spy(
         spyOn(fs.promises, "rename").mockImplementation((async (
            from: fs.PathLike,
            to: fs.PathLike,
         ) =>
            fromCreating(from)
               ? new Promise(() => {})
               : rename(from, to)) as typeof fs.promises.rename),
      );
      void s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [{ name: "sales", location: source("sales", "1.0.0") }],
      });
      const creating = path.join(serverRoot, "publisher_data", ".creating");
      const staged = () =>
         fs.existsSync(creating)
            ? fs
                 .readdirSync(creating)
                 .flatMap((e) =>
                    fs.existsSync(path.join(creating, e, "sales")) ? [e] : [],
                 )
            : [];
      const rows = async () =>
         (await (
            s as unknown as {
               storageManager: {
                  getRepository(): {
                     getEnvironmentByName(name: string): Promise<unknown>;
                  };
               };
            }
         ).storageManager
            .getRepository()
            .getEnvironmentByName(ENV)) !== null;
      for (let i = 0; i < 200 && !(await rows()); i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(await rows()).toBe(true);
      expect(staged()).toHaveLength(1);

      // The next boot's move in fails: the stage stays.
      restoreSpies();
      await closeStore();
      spy(
         spyOn(fs.promises, "rename").mockImplementation((async (
            from: fs.PathLike,
            to: fs.PathLike,
         ) =>
            fromCreating(from)
               ? Promise.reject(new Error("EBUSY: resource busy"))
               : rename(from, to)) as typeof fs.promises.rename),
      );
      await boot();
      expect(staged()).toHaveLength(1);

      // And the boot after it moves the package in.
      await expectNextBootServes();
      expect(
         fs.existsSync(path.join(environmentDir(), "sales", "publisher.json")),
      ).toBe(true);
      expect(fs.existsSync(creating)).toBe(false);
   }, 60_000);

   it("a later create of the same name never adopts the stage a failed create left", async () => {
      const s = await emptyBoot();
      // The first create's row write fails, and so does removing its stage.
      spy(
         spyOn(
            EnvironmentRepository.prototype,
            "createEnvironment",
         ).mockRejectedValue(new Error("the store did not answer")),
      );
      const rm = fs.promises.rm;
      spy(
         spyOn(fs.promises, "rm").mockImplementation((async (
            target: fs.PathLike,
            options?: fs.RmOptions,
         ) => {
            if (String(target).includes(`${path.sep}.creating${path.sep}`)) {
               return;
            }
            return rm(target, options);
         }) as typeof fs.promises.rm),
      );
      await expect(
         s.addEnvironment({
            name: ENV,
            connections: [],
            packages: [{ name: "sales", location: source("sales", "1.0.0") }],
         }),
      ).rejects.toThrow("the store did not answer");
      const creating = path.join(serverRoot, "publisher_data", ".creating");
      expect(fs.readdirSync(creating)).toHaveLength(1);
      restoreSpies();

      // A later create of the same name succeeds, with a package of its own.
      await s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [{ name: "orders", location: source("orders", "1.0.0") }],
      });
      expect(fs.readdirSync(creating)).toHaveLength(1);

      await closeStore();
      nextOpenReplaysTheLog();
      const again = await boot();
      expect(again.recoveryUnsettled).toBeUndefined();
      // The earlier create never committed: its stage goes, and none of its
      // packages joins the later environment.
      const listed = (
         await (
            await again.getEnvironment(parseEnvironmentName(ENV))
         ).listPackages()
      ).map((p) => p.name);
      expect(listed).toEqual(["orders"]);
      expect(fs.existsSync(path.join(environmentDir(), "sales"))).toBe(false);
      expect(fs.existsSync(creating) ? fs.readdirSync(creating) : []).toEqual(
         [],
      );
   }, 60_000);

   it("an environment create cut after its row, with one of its packages moved in", async () => {
      const s = await emptyBoot();
      // The crash: the second move out of `.creating/` never returns.
      const rename = fs.promises.rename;
      let moves = 0;
      spy(
         spyOn(fs.promises, "rename").mockImplementation((async (
            from: fs.PathLike,
            to: fs.PathLike,
         ) => {
            if (
               String(from).includes(`${path.sep}.creating${path.sep}`) &&
               !path.basename(String(from)).startsWith(".") &&
               ++moves === 2
            ) {
               return new Promise(() => {});
            }
            return rename(from, to);
         }) as typeof fs.promises.rename),
      );
      void s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [
            { name: "orders", location: source("orders", "1.0.0") },
            { name: "sales", location: source("sales", "1.0.0") },
         ],
      });
      for (let i = 0; i < 300 && moves < 2; i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(moves).toBe(2);

      await expectNextBootServes();
      // Both are listed: the one the create moved in, and the one the boot did.
      const listed = (
         await (
            await store!.getEnvironment(parseEnvironmentName(ENV))
         ).listPackages()
      )
         .map((p) => p.name)
         .sort();
      expect(listed).toEqual(["orders", "sales"]);
      expect(
         fs.existsSync(path.join(serverRoot, "publisher_data", ".creating")),
      ).toBe(false);
   }, 60_000);

   it("an environment create cut after its row, before its packages moved in", async () => {
      const s = await emptyBoot();
      // The crash: the move out of `.creating/` never returns.
      const rename = fs.promises.rename;
      spy(
         spyOn(fs.promises, "rename").mockImplementation((async (
            from: fs.PathLike,
            to: fs.PathLike,
         ) => {
            // A staged package's move, not the create's own record.
            if (
               String(from).includes(`${path.sep}.creating${path.sep}`) &&
               !path.basename(String(from)).startsWith(".")
            ) {
               return new Promise(() => {});
            }
            return rename(from, to);
         }) as typeof fs.promises.rename),
      );
      void s.addEnvironment({
         name: ENV,
         connections: [],
         packages: [{ name: "sales", location: source("sales", "1.0.0") }],
      });
      const rows = async () =>
         (await (
            s as unknown as {
               storageManager: {
                  getRepository(): {
                     getEnvironmentByName(name: string): Promise<unknown>;
                  };
               };
            }
         ).storageManager
            .getRepository()
            .getEnvironmentByName(ENV)) !== null;
      for (let i = 0; i < 200 && !(await rows()); i++) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(await rows()).toBe(true);
      expect(fs.existsSync(path.join(environmentDir(), "sales"))).toBe(false);

      await expectNextBootServes();
      // Its row was written, so its package is moved in, not swept.
      expect(
         fs.existsSync(path.join(environmentDir(), "sales", "publisher.json")),
      ).toBe(true);
      // And listed, with a row of its own, so it is served after any boot.
      const listed = async () =>
         (
            await (
               await store!.getEnvironment(parseEnvironmentName(ENV))
            ).listPackages()
         ).map((p) => p.name);
      expect(await listed()).toEqual(["sales"]);
      await closeStore();
      await boot();
      expect(await listed()).toEqual(["sales"]);
   }, 60_000);

   // The locks are released: what follows takes the package's lock again.
   async function deleteStoppedPastItsLocks(
      environment: Environment,
      name: string,
   ): Promise<void> {
      const stopped = spyOn(
         VersionService.prototype as unknown as {
            finishPackageRemoval(): Promise<boolean>;
         },
         "finishPackageRemoval",
      ).mockRejectedValue(new Error("the process died here"));
      try {
         await expect(
            environment.getVersionService()!.deleteVersion(name, "1.0.0"),
         ).rejects.toThrow("the process died here");
      } finally {
         stopped.mockRestore();
      }
   }

   for (const [names, logReplayed] of [
      [["sales"], false],
      [["sales"], true],
      [["sales", "orders"], false],
      [["sales", "orders"], true],
   ] as const) {
      it(`${names.length === 1 ? "a last version's delete" : "two last versions' deletes"} stopped once the locks are released, ${logReplayed ? "the log replayed" : "stopped cleanly"}`, async () => {
         const { environment } = await firstBoot();
         for (const name of names) await publish(environment, name, "1.0.0");
         for (const name of names) {
            await deleteStoppedPastItsLocks(environment, name);
         }

         await expectNextBootServes({ logReplayed });
         for (const name of names) {
            expect(fs.existsSync(path.join(environmentDir(), name))).toBe(
               false,
            );
         }
      }, 60_000);
   }

   it("a last version's delete cut between its rows and its folder, the log replayed", async () => {
      const { environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      spy(
         spyOn(VersionStore.prototype, "removePackage").mockRejectedValue(
            new Error("the process died here"),
         ),
      );
      await expect(
         environment.getVersionService()!.deleteVersion("sales", "1.0.0"),
      ).rejects.toThrow("the process died here");

      await expectNextBootServes({ logReplayed: true });
      expect(fs.existsSync(path.join(environmentDir(), "sales"))).toBe(false);
   }, 60_000);

   it("a stopped last version's delete, then a publish of another version", async () => {
      const { environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      await deleteStoppedPastItsLocks(environment, "sales");
      await publish(environment, "sales", "2.0.0");

      await expectNextBootServes();
      expect(fs.readdirSync(path.join(environmentDir(), "sales"))).toEqual([
         "2.0.0",
      ]);
   }, 60_000);

   it("a last version deleted while a publish that is then refused ran, cut before the package's folder is removed", async () => {
      const { environment } = await firstBoot();
      await publish(environment, "sales", "1.0.0");
      let reached!: () => void;
      let release!: () => void;
      const publishing = new Promise<void>((resolve) => (reached = resolve));
      const gate = new Promise<void>((resolve) => (release = resolve));
      spy(
         spyOn(VersionStore.prototype, "markCommitting").mockImplementation(
            async () => {
               reached();
               await gate;
               throw new Error("refused");
            },
         ),
      );
      const refused = publish(environment, "sales", "2.0.0").catch(
         (error: Error) => error.message,
      );
      await publishing;
      // The package stays for that publish, which removes it when it ends.
      const { packageRemoved } = await environment
         .getVersionService()!
         .deleteVersion("sales", "1.0.0");
      expect(packageRemoved).toBe(false);
      const removePackage = spy(
         spyOn(VersionStore.prototype, "removePackage").mockRejectedValue(
            new Error("the process died here"),
         ),
      );
      release();
      expect(await refused).toBe("refused");
      expect(removePackage).toHaveBeenCalled();
      // Its row is gone, so an empty folder left here would be published
      // again if the config named the package (#3092).
      expect(fs.existsSync(path.join(environmentDir(), "sales"))).toBe(false);

      await expectNextBootServes();
   }, 60_000);
});
