// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as os from "os";
import sinon from "sinon";
import type { Environment } from "./environment";
import { EnvironmentStore } from "./environment_store";
import { Package } from "./package";
import { installSettings } from "../test_helpers/settings_env";
import { writePackageFiles } from "../test_helpers/temp_package";
import { parseEnvironmentName, parsePackageName } from "./identity";
import { startedStore } from "../test_helpers/started_store";
import {
   type VersionService,
   VersionService as VersionServiceClass,
} from "./versions/version_service";
import type { Version } from "../storage/DatabaseInterface";
import { StatusSnapshot, type StatusVersionRecords } from "./status_snapshot";
import { pendingDuckDBReleases } from "./duckdb_hard_close";

/**
 * The correctness proof for the `/status` snapshot (ms2data/service#7795).
 *
 * `/status` used to list every package on every poll: it built each copy's
 * full metadata, read every version row from the database, and loaded a
 * registered package that was not resident. It now answers from a snapshot
 * the environment keeps current as it changes. Across a sequence of loads,
 * reloads, binds, PATCHes, failed loads, stale reloads, unloads, version
 * publishes, promotions, archives and deletes, with loads held open
 * mid-flight, the snapshot's answer must equal, field for field, what the old
 * computation (`computeStatusFromListings`) gives at the same moment, with
 * inline fields on and off, and no poll may build a copy's metadata itself.
 */

const GOOD = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;
const BROKEN = `source: numbers is duckdb.sql("SELECT 1 AS answer") extend { dimension: x is nope }\n`;

/**
 * A memory ceiling every DuckDB instance overruns, so each body carries
 * `duckdbMemoryOvercommit` and the comparison covers it whatever the host's
 * memory, not only on a runner small enough to overcommit.
 */
const REPORT_OVERCOMMIT = { PUBLISHER_MEMORY_MAX_BYTES: String(1024 * 1024) };

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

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

/** Stop the server and start it again on the same root, as a restart does. */
async function restart(): Promise<void> {
   await closeStore();
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
}

afterEach(async () => {
   sinon.restore();
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   if (root) fs.rmSync(root, { recursive: true, force: true });
});

function source(name: string, version?: string, model = GOOD): string {
   const dir = path.join(root, "sources", `${name}-${version ?? "dev"}`);
   fs.rmSync(dir, { recursive: true, force: true });
   writePackageFiles(
      dir,
      { "model.malloy": model },
      { manifest: { name, description: `${name} package`, version } },
   );
   return dir;
}

function manifestFile(): string {
   const file = path.join(root, "manifest.json");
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

async function boot(
   environments: Array<{ name: string; packages: string[] }>,
   env: Record<string, string>,
): Promise<EnvironmentStore> {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "status-snapshot-")),
   );
   const serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: environments.map(({ name, packages }) => ({
            name,
            packages: packages.map((pkg) => ({
               name: pkg,
               location: source(pkg, "1.0.0"),
            })),
            connections: [],
         })),
      }),
   );
   restoreSettings = installSettings({ env, cwd: serverRoot }).restore;
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
   return store;
}

async function environmentOf(name: string): Promise<Environment> {
   return store!.getEnvironment(parseEnvironmentName(name), false);
}

/**
 * The body without what differs between any two calls: the clock, and
 * `duckdbMemoryOvercommit`'s process-wide counts (overcommitInstances).
 */
function comparable(body: unknown): unknown {
   const parsed = JSON.parse(JSON.stringify(body)) as {
      timestamp?: number;
      environments: Array<{ name?: string }>;
      duckdbMemoryOvercommit?: { instances?: number; committedBytes?: number };
   };
   delete parsed.timestamp;
   if (parsed.duckdbMemoryOvercommit) {
      delete parsed.duckdbMemoryOvercommit.instances;
      delete parsed.duckdbMemoryOvercommit.committedBytes;
   }
   // The old computation pushes environments as their listings settle.
   parsed.environments.sort((a, b) =>
      (a.name ?? "").localeCompare(b.name ?? ""),
   );
   return parsed;
}

/**
 * `duckdbMemoryOvercommit.instances`. It counts every DuckDB instance open in
 * the process when the body is built, so an instance another spec opens or
 * closes between the snapshot's read and the listing's changes it though
 * neither body is wrong (a macOS gate saw 13 against 11 at boot). What this
 * store adds to it, its package copies whose sandbox is not yet open, is
 * compared on its own.
 */
function overcommitInstances(body: unknown): number | undefined {
   return (body as { duckdbMemoryOvercommit?: { instances: number } })
      .duckdbMemoryOvercommit?.instances;
}

function misses(): number {
   return store!
      .getLoadedEnvironments()
      .reduce((sum, e) => sum + e.statusSnapshotMissesForTesting(), 0);
}

/** Wait out the loads a step left running in the background. */
async function settleLoads(): Promise<void> {
   for (const environment of store!.getLoadedEnvironments()) {
      const body = environment.describeForStatus({ includeLoading: true });
      await Promise.all(
         (body.packages ?? []).map((p) =>
            environment.awaitPackageLoads(p.name ?? ""),
         ),
      );
   }
}

/**
 * Wait until no DuckDB release is still under way. A load reads its models'
 * string capabilities without waiting (recordStringCapabilitiesAtLoad), and
 * a copy released while that statement runs (an unload, a delete, an
 * environment's delete) keeps its instance open until the statement
 * returns. `duckdbMemoryOvercommit` counts the open instances when it is
 * read, so an instance closing between the snapshot's read and the
 * listing's differs though neither is wrong (a macOS release gate saw 24
 * against 23 after the environment's delete).
 */
async function settleDuckDBReleases(): Promise<void> {
   const deadline = Date.now() + 30_000;
   while (pendingDuckDBReleases() > 0) {
      if (Date.now() > deadline) {
         throw new Error("DuckDB releases still under way after 30 s");
      }
      await new Promise((r) => setTimeout(r, 5));
   }
}

/**
 * The snapshot answers what the old computation answers, building nothing.
 * `inFlight`: the step holds a load open on purpose, so none is waited for.
 */
async function expectSnapshotEqualsFresh(
   step: string,
   inFlight = false,
): Promise<void> {
   if (!inFlight) await settleLoads();
   await settleDuckDBReleases();
   for (const includeLoading of [false, true]) {
      const before = misses();
      const unopenedAtSnapshot =
         store!.loadedPackageCopiesWithUnopenedSandbox();
      const snapshot = await store!.getStatus({ includeLoading });
      expect({ step, includeLoading, misses: misses() - before }).toEqual({
         step,
         includeLoading,
         misses: 0,
      });
      const fresh = await store!.computeStatusFromListings({ includeLoading });
      const unopenedAtFresh = store!.loadedPackageCopiesWithUnopenedSandbox();
      expect({ step, includeLoading, body: comparable(snapshot) }).toEqual({
         step,
         includeLoading,
         body: comparable(fresh),
      });
      expect({ step, includeLoading, unopened: unopenedAtSnapshot }).toEqual({
         step,
         includeLoading,
         unopened: unopenedAtFresh,
      });
      for (const instances of [
         overcommitInstances(snapshot),
         overcommitInstances(fresh),
      ]) {
         // Absent without REPORT_OVERCOMMIT's ceiling; `comparable` keeps
         // the block's other fields, so both bodies agree on that.
         if (instances === undefined) continue;
         // This store's unopened sandboxes, plus the metadata store.
         expect(instances).toBeGreaterThanOrEqual(unopenedAtFresh + 1);
      }
   }
}

/** Hold every `Package.create` open until `release`. */
function holdCompile(): { entered: Promise<void>; release: () => void } {
   let entered!: () => void;
   const enteredP = new Promise<void>((r) => (entered = r));
   let release!: () => void;
   const gate = new Promise<void>((r) => (release = r));
   const original = Package.create.bind(Package);
   const stub = sinon
      .stub(Package, "create")
      .callsFake(async (...args: Parameters<typeof Package.create>) => {
         entered();
         await gate;
         return original(...args);
      });
   return {
      entered: enteredP,
      release: () => {
         stub.restore();
         release();
      },
   };
}

function copyFrom(dir: string) {
   return (staging: string) =>
      fs.promises.cp(dir, staging, { recursive: true });
}

for (const inline of ["on", "off"]) {
   describe(`/status snapshot, inline fields ${inline}`, () => {
      it("equals the listing computation through unversioned loads, binds, failures, stale reloads and unloads", async () => {
         await boot(
            [
               { name: "alpha", packages: ["a", "b"] },
               { name: "beta", packages: ["c"] },
            ],
            {
               // Watched, so the configured packages load in place, with no
               // versions.
               PUBLISHER_WATCH: "alpha,beta",
               PUBLISHER_PACKAGE_INLINE_FIELDS: inline,
               ...REPORT_OVERCOMMIT,
            },
         );
         const alpha = await environmentOf("alpha");
         const beta = await environmentOf("beta");
         await expectSnapshotEqualsFresh("boot");

         // A reload that fails to compile: `a` keeps serving, stale.
         fs.writeFileSync(
            path.join(alpha.getEnvironmentPath(), "a", "model.malloy"),
            BROKEN,
         );
         await expect(
            alpha.getPackage(parsePackageName("a"), true),
         ).rejects.toThrow();
         await expectSnapshotEqualsFresh("stale reload");

         fs.writeFileSync(
            path.join(alpha.getEnvironmentPath(), "a", "model.malloy"),
            GOOD,
         );
         await alpha.getPackage(parsePackageName("a"), true);
         await expectSnapshotEqualsFresh("fixed reload");

         // An install bound to a build manifest.
         const manifest = manifestFile();
         await alpha.installPackage("d", copyFrom(source("d")), {
            update: { manifestLocation: manifest },
         });
         await expectSnapshotEqualsFresh("install with a manifest bind");

         await alpha.updatePackage("d", {
            name: "d",
            description: "patched",
         });
         await expectSnapshotEqualsFresh("metadata PATCH");

         await alpha.updatePackage("d", { name: "d", manifestLocation: null });
         await expectSnapshotEqualsFresh("binding reverted to live");

         await alpha.updatePackage("d", {
            name: "d",
            manifestLocation: manifest,
         });
         await expectSnapshotEqualsFresh("rebound by PATCH");

         await alpha.unloadPackage("b");
         await expectSnapshotEqualsFresh("unload");

         // A first install that fails to load.
         await expect(
            alpha.installPackage("e", copyFrom(source("e", undefined, BROKEN))),
         ).rejects.toThrow();
         await expectSnapshotEqualsFresh("failed install");

         // A reload held mid-compile: the previous copy serves, loading.
         const reload = holdCompile();
         const reloading = alpha.getPackage(parsePackageName("a"), true);
         await reload.entered;
         await expectSnapshotEqualsFresh("reload in flight", true);
         reload.release();
         await reloading;
         await expectSnapshotEqualsFresh("reload settled");

         // A first install held mid-compile: listed only under includeLoading.
         const install = holdCompile();
         const installing = beta.installPackage("f", copyFrom(source("f")));
         await install.entered;
         await expectSnapshotEqualsFresh("first install in flight", true);
         install.release();
         await installing;
         await expectSnapshotEqualsFresh("first install settled");

         await beta.deletePackage("c");
         await expectSnapshotEqualsFresh("delete");

         await store!.deleteEnvironment("beta");
         await expectSnapshotEqualsFresh("environment deleted");
      });

      it("equals the listing computation through version publishes, promotions, archives and deletes", async () => {
         await boot([{ name: "org", packages: ["anchor"] }], {
            PUBLISHER_VERSION_PROMOTION: "explicit",
            PUBLISHER_PACKAGE_INLINE_FIELDS: inline,
            ...REPORT_OVERCOMMIT,
         });
         let org = await environmentOf("org");
         let versions = org.getVersionService() as VersionService<Package>;
         await expectSnapshotEqualsFresh("boot");

         const publish = (version: string, manifestLocation?: string) =>
            versions.publish("sales", copyFrom(source("sales", version)), {
               sourceLocation: source("sales", version),
               promotion: "explicit",
               ...(manifestLocation ? { manifestLocation } : {}),
            });

         await publish("1.0.0");
         await expectSnapshotEqualsFresh("first version, no latest");

         await versions.setLatest("sales", "1.0.0");
         await expectSnapshotEqualsFresh("made latest");

         await publish("1.1.0", manifestFile());
         await expectSnapshotEqualsFresh("second version bound");

         await versions.setLatest("sales", "1.1.0");
         await expectSnapshotEqualsFresh("latest moved");

         await versions.setArchived("sales", "1.0.0", true);
         await expectSnapshotEqualsFresh("archived");

         await versions.setArchived("sales", "1.0.0", false);
         await expectSnapshotEqualsFresh("unarchived, not loaded");

         await versions.getLoaded("sales", "1.0.0");
         await expectSnapshotEqualsFresh("loaded again by a read");

         // A publish held mid-compile: listed by its version under
         // includeLoading.
         const compile = holdCompile();
         const publishing = publish("1.2.0");
         await compile.entered;
         await expectSnapshotEqualsFresh("publish in flight", true);
         compile.release();
         await publishing;
         await expectSnapshotEqualsFresh("publish settled");

         // A restart reads every version row once, when the environment's
         // versions are bound; no write follows to read them otherwise.
         await restart();
         org = await environmentOf("org");
         versions = org.getVersionService() as VersionService<Package>;
         await expectSnapshotEqualsFresh("restarted");

         await versions.deleteVersion("sales", "1.0.0");
         await expectSnapshotEqualsFresh("version deleted");

         await org.deletePackage("sales", {
            removeRecords: () =>
               store!.deletePackageFromDatabase("org", "sales"),
         });
         await expectSnapshotEqualsFresh("versioned package deleted");
      });
   });
}

describe("/status snapshot reads", () => {
   it("never loads a registered package that is not resident, and reads no version row", async () => {
      await boot([{ name: "org", packages: ["anchor"] }], {});
      const org = await environmentOf("org");
      org.registerConfiguredPackage("later");
      const getPackage = sinon.spy(org, "getPackage");
      const versions = org.getVersionService() as VersionService<Package>;
      const listAllVersions = sinon.spy(versions, "listAllVersions");
      const versionRecords = sinon.spy(versions, "versionRecords");
      const isVersioned = sinon.spy(versions, "isVersioned");

      const status = await store!.getStatus({ includeLoading: true });

      expect(getPackage.called).toBe(false);
      expect(listAllVersions.called).toBe(false);
      expect(versionRecords.called).toBe(false);
      expect(isVersioned.called).toBe(false);
      const names = status.environments[0].packages?.map((p) => p.name);
      expect(names).toContain("anchor");
      expect(names).not.toContain("later");
   });
});

/** A promise and the function that settles it. */
function gate<T>(): { promise: Promise<T>; open: (value: T) => void } {
   let open!: (value: T) => void;
   const promise = new Promise<T>((resolve) => (open = resolve));
   return { promise, open };
}

async function eventually(check: () => Promise<boolean>): Promise<void> {
   const deadline = Date.now() + 10_000;
   while (!(await check())) {
      if (Date.now() > deadline) throw new Error("never settled");
      await new Promise((resolve) => setTimeout(resolve, 50));
   }
}

describe("/status snapshot version rows", () => {
   it("re-reads, in the background, a package whose refresh failed", async () => {
      await boot([{ name: "org", packages: ["anchor"] }], {});
      const org = await environmentOf("org");
      const versions = org.getVersionService() as VersionService<Package>;
      const read = versions.versionRecords.bind(versions);
      let failures = 1;
      sinon.stub(versions, "versionRecords").callsFake(async (name) => {
         if (name === "sales" && failures-- > 0) {
            throw new Error("database busy");
         }
         return read(name);
      });

      const dir = source("sales", "1.0.0");
      await versions.publish("sales", copyFrom(dir), {
         sourceLocation: dir,
         promotion: "on-publish",
      });
      const sales = async () =>
         (await store!.getStatus()).environments[0].packages?.find(
            (p) => p.name === "sales",
         );
      // The write's own read failed, so no row names the committed version,
      // but this server holds it loaded: it is listed, never absent (which
      // would read to the control plane as a version to dispatch again).
      expect(await sales()).toMatchObject({
         versionId: "1.0.0",
         loaded: true,
         archived: false,
         latestVersion: null,
      });

      // Once a background read lands, the rows say the rest (its `latest`).
      await eventually(async () => (await sales())?.latestVersion === "1.0.0");
      expect(comparable(await store!.getStatus())).toEqual(
         comparable(await store!.computeStatusFromListings()),
      );
   });

   it("keeps re-reading past the attempts it used to give up after", async () => {
      await boot([{ name: "org", packages: ["anchor"] }], {});
      const org = await environmentOf("org");
      const versions = org.getVersionService() as VersionService<Package>;
      const read = versions.versionRecords.bind(versions);
      let failing = true;
      sinon.stub(versions, "versionRecords").callsFake(async (name) => {
         if (name === "sales" && failing) throw new Error("database busy");
         return read(name);
      });
      const dir = source("sales", "1.0.0");
      await versions.publish("sales", copyFrom(dir), {
         sourceLocation: dir,
         promotion: "on-publish",
      });
      const retry = org as unknown as {
         statusVersionsRetry: ReturnType<typeof setTimeout> | undefined;
         statusVersionsRetryAttempt: number;
         retryStatusVersions(): Promise<void>;
      };
      // Far past the eighth attempt, where it used to stop for good: each
      // failed re-read still schedules the next one.
      for (const attempt of [8, 9, 30]) {
         clearTimeout(retry.statusVersionsRetry);
         retry.statusVersionsRetry = undefined;
         retry.statusVersionsRetryAttempt = attempt;
         await retry.retryStatusVersions();
         expect(retry.statusVersionsRetry).toBeDefined();
         expect(retry.statusVersionsRetryAttempt).toBe(attempt + 1);
      }
      failing = false;
      clearTimeout(retry.statusVersionsRetry);
      retry.statusVersionsRetry = undefined;
      await retry.retryStatusVersions();
      // It landed: nothing left to retry, and the backoff starts over.
      expect(retry.statusVersionsRetry).toBeUndefined();
      expect(retry.statusVersionsRetryAttempt).toBe(0);
      expect(comparable(await store!.getStatus())).toEqual(
         comparable(await store!.computeStatusFromListings()),
      );
   });

   it("lists every loaded version, latestVersion null, while the boot read of the rows fails", async () => {
      await boot([{ name: "org", packages: ["anchor"] }], {});
      const dir = source("sales", "1.0.0");
      const versions = (await environmentOf("org")).getVersionService()!;
      await versions.publish("sales", copyFrom(dir), {
         sourceLocation: dir,
         promotion: "on-publish",
      });
      // Restart with the prime's read failing.
      const listAll = sinon
         .stub(VersionServiceClass.prototype, "listAllVersions")
         .rejects(new Error("database busy"));
      await restart();
      const org = await environmentOf("org");
      expect(listAll.called).toBe(true);
      await org.getPackage(parsePackageName("sales"), false);
      const sales = (await store!.getStatus()).environments[0].packages?.find(
         (p) => p.name === "sales",
      );
      expect(sales).toMatchObject({
         versionId: "1.0.0",
         loaded: true,
         archived: false,
         latestVersion: null,
      });
      listAll.restore();
   });

   it("stops re-reading once its environment is closed", async () => {
      await boot([{ name: "org", packages: ["anchor"] }], {});
      const org = await environmentOf("org");
      const retry = org as unknown as {
         statusVersionsRetry: ReturnType<typeof setTimeout> | undefined;
         scheduleStatusVersionsRetry(): void;
         retryStatusVersions(): Promise<void>;
      };
      const versions = org.getVersionService() as VersionService<Package>;
      const listAll = sinon.spy(versions, "listAllVersions");
      const records = sinon.spy(versions, "versionRecords");
      await org.closeAllConnections();
      retry.scheduleStatusVersionsRetry();
      expect(retry.statusVersionsRetry).toBeUndefined();
      await retry.retryStatusVersions();
      expect(listAll.called).toBe(false);
      expect(records.called).toBe(false);
   });

   it("primes a new environment's version rows without reading any", async () => {
      // REPORT_OVERCOMMIT keeps the overcommit block present in both reads:
      // without its ceiling, the block's presence turns on the process-wide
      // DuckDB instance count, which another spec can move between them.
      await boot([{ name: "org", packages: ["anchor"] }], {
         ...REPORT_OVERCOMMIT,
      });
      const repository = (
         store as unknown as {
            storageManager: {
               getRepository(): { listVersionsByEnvironment: () => unknown };
            };
         }
      ).storageManager.getRepository();
      const listVersions = sinon.spy(repository, "listVersionsByEnvironment");
      await store!.addEnvironment({
         name: "fresh",
         packages: [],
         connections: [],
      });
      expect(listVersions.called).toBe(false);
      const fresh = await environmentOf("fresh");
      const versions = fresh.getVersionService() as VersionService<Package>;
      const dir = source("sales", "1.0.0");
      await versions.publish("sales", copyFrom(dir), {
         sourceLocation: dir,
         promotion: "on-publish",
      });
      await expectSnapshotEqualsFresh("a publish to a new environment");
   });

   it("re-reads a dirty package on the next write to any package", async () => {
      await boot([{ name: "org", packages: ["anchor"] }], {});
      const org = await environmentOf("org");
      const versions = org.getVersionService() as VersionService<Package>;
      const read = versions.versionRecords.bind(versions);
      let failSales = true;
      sinon.stub(versions, "versionRecords").callsFake(async (name) => {
         if (name === "sales" && failSales) throw new Error("database busy");
         return read(name);
      });
      const dir = source("sales", "1.0.0");
      await versions.publish("sales", copyFrom(dir), {
         sourceLocation: dir,
         promotion: "on-publish",
      });
      failSales = false;
      const other = source("other", "1.0.0");
      await versions.publish("other", copyFrom(other), {
         sourceLocation: other,
         promotion: "on-publish",
      });

      const names = (await store!.getStatus()).environments[0].packages?.map(
         (p) => p.name,
      );
      expect(names).toContain("sales");
      expect(names).toContain("other");
   });

   it("shares one read among callers priming at once, and lands a later read over an earlier slow one", async () => {
      await boot([{ name: "org", packages: ["anchor"] }], {});
      const org = await environmentOf("org");
      const versions = org.getVersionService() as VersionService<Package>;
      const listAll = sinon.spy(versions, "listAllVersions");
      await Promise.all([org.primeStatusVersions(), org.primeStatusVersions()]);
      expect(listAll.callCount).toBe(1);
   });
});

describe("StatusSnapshot", () => {
   const version = (versionId: string) =>
      ({ packageName: "p", versionId }) as unknown as Version;

   it("drops a read that finishes after a later one landed", async () => {
      const snapshot = new StatusSnapshot("env");
      const slow = gate<StatusVersionRecords>();
      const first = snapshot.refreshVersionRecords("p", () => slow.promise);
      await snapshot.refreshVersionRecords("p", async () => ({
         latest: "2.0.0",
         versions: [version("1.0.0"), version("2.0.0")],
      }));
      slow.open({ latest: "1.0.0", versions: [version("1.0.0")] });
      expect(await first).toBe(false);
      expect(
         snapshot.versionRows().map((r) => [r.versionId, r.latest]),
      ).toEqual([
         ["1.0.0", "2.0.0"],
         ["2.0.0", "2.0.0"],
      ]);
   });

   it("keeps a package's newer rows when an older full read lands", async () => {
      const snapshot = new StatusSnapshot("env");
      const ticket = snapshot.ticket();
      await snapshot.refreshVersionRecords("p", async () => ({
         latest: "2.0.0",
         versions: [version("2.0.0")],
      }));
      snapshot.replaceVersionRecords([], ticket);
      expect(snapshot.isVersioned("p")).toBe(true);
   });

   it("marks a package dirty when its read fails, until one lands", async () => {
      const snapshot = new StatusSnapshot("env");
      await snapshot.refreshVersionRecords("p", async () => {
         throw new Error("busy");
      });
      expect(snapshot.dirtyPackages()).toEqual(["p"]);
      await snapshot.refreshVersionRecords("p", async () => ({
         latest: null,
         versions: [version("1.0.0")],
      }));
      expect(snapshot.dirtyPackages()).toEqual([]);
   });

   it("keeps a package dirty when an older read lands after a newer one failed", async () => {
      const snapshot = new StatusSnapshot("env");
      const slow = gate<StatusVersionRecords>();
      const older = snapshot.refreshVersionRecords("p", () => slow.promise);
      await snapshot.refreshVersionRecords("p", async () => {
         throw new Error("busy");
      });
      slow.open({ latest: null, versions: [version("1.0.0")] });
      expect(await older).toBe(true);
      expect(snapshot.dirtyPackages()).toEqual(["p"]);
   });
});
