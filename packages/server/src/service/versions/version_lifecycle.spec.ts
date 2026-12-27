// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Lock } from "../locks";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   internalErrorToHttpError,
   PackageLoadTimeoutError,
   PackageVersionError,
   type PackageVersionErrorReason,
   VersionFilesMissingError,
} from "../../errors";
import { logger } from "../../logger";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { VersionHost, VersionService } from "./version_service";
import { VersionStore } from "./version_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../test_helpers/temp_storage";
import { restoredSpies } from "../../test_helpers/restored_spies";
import {
   runExclusiveUnlessAborted,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";
import { standaloneVersionSlots } from "../../test_helpers/version_slots";

const spied = restoredSpies();

// The lifecycle rules: list, get, archive/unarchive, manifest binding and the
// `latest` pointer, against a real registry and real version folders. The host
// is a fake that records what the rules asked of it.

const ENV_ID = "env-1";
const PKG = "sales";

interface Loaded {
   versionId: string;
   manifest: string | null;
}

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let log: string[];
let building: Set<string>;
let failLoad: Set<string>;
/** Loads of these versions wait until the test releases them. */
let heldLoads: Map<string, Promise<void>>;
/** Called when a load of that version starts, before any hold (see loadStarts). */
let loadStarted: Map<string, () => void>;
let failBind: boolean;
/** Runs inside each bind, before it records what it bound. */
let duringBind: (() => Promise<void>) | undefined;
let throwOnArchive: boolean;
/** Each deleted version's row, read when its cleanup started. */
let rowsAtCleanup: Promise<unknown>[];

function host(): VersionHost<Loaded> {
   const lock = new Lock("package", PKG);
   return {
      loadVersion: async (_pkg, _path, version) => {
         loadStarted.get(version.versionId)?.();
         await heldLoads.get(version.versionId);
         if (failLoad.has(version.versionId)) {
            throw new Error(`cannot load ${version.versionId}`);
         }
         log.push(`load ${version.versionId}`);
         return {
            versionId: version.versionId,
            manifest: version.manifestPath,
         };
      },
      releaseVersion: (_pkg, versionId) => log.push(`release ${versionId}`),
      bindVersionManifest: async (loaded, manifestPath) => {
         await duringBind?.();
         if (failBind) throw new Error("bind failed");
         loaded.manifest = manifestPath;
         log.push(`bind ${loaded.versionId} ${manifestPath}`);
      },
      downloaderFor: (_pkg, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      admit: () => {},
      ...standaloneVersionSlots(),
      withPackageLock: (_pkg, fn) => lock.run(fn),
      assertNoPackageCaseConflict: async () => {},
      isWatchMounted: async () => false,
      holdingUnversionedReads: (_packageName, fn) => fn(),
      retireUnversioned: () => {},
      boundManifestOf: (loaded) => loaded.manifest,
      onVersionLoaded: (_pkg, loaded, isLatest) =>
         log.push(`served ${loaded.versionId}${isLatest ? " latest" : ""}`),
      isVersionBuilding: (_pkg, versionId) => building.has(versionId),
      onVersionArchived: (_pkg, versionId) => {
         if (throwOnArchive) throw new Error("reclaim could not start");
         log.push(`reclaim ${versionId}`);
      },
      recheckUnarchived: async (packageName, versionId) => {
         // Whether the row still says archived: the re-check comes first.
         const row = await repo.getVersion(ENV_ID, packageName, versionId);
         log.push(`recheck ${versionId}${row?.archivedAt ? " archived" : ""}`);
      },
      onVersionDeleted: (packageName, versionId) => {
         log.push(`cleanup ${versionId}`);
         // Whether the row is still there says the cleanup came after it went.
         rowsAtCleanup.push(repo.getVersion(ENV_ID, packageName, versionId));
      },
      packageRemoved: (packageName) => log.push(`removed ${packageName}`),
   };
}

function service() {
   return new VersionService<Loaded>(
      repo,
      ENV_ID,
      new VersionStore(envPath),
      host(),
   );
}

async function publish(
   svc: VersionService<Loaded>,
   versionId: string,
   promotion: "on-publish" | "explicit" = "on-publish",
   model = `// ${versionId}`,
) {
   const dir = path.join(root, "src", versionId);
   writePackageFiles(
      dir,
      {
         "model.malloy": model,
      },
      { manifest: { name: PKG, version: versionId } },
   );
   return svc.publish(
      PKG,
      async (staging) => {
         await fs.promises.cp(dir, staging, { recursive: true });
      },
      { sourceLocation: dir, promotion },
   );
}

async function expectReason(
   promise: Promise<unknown>,
   reason: PackageVersionErrorReason,
) {
   const error = await promise.then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeInstanceOf(PackageVersionError);
   expect((error as PackageVersionError).reason).toBe(reason);
}

const latest = async () =>
   (await repo.getPackageByName(ENV_ID, PKG))?.latestVersion ?? null;

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("version-lifecycle-", {
      id: ENV_ID,
      name: "env",
   }));
   log = [];
   building = new Set();
   failLoad = new Set();
   heldLoads = new Map();
   loadStarted = new Map();
   failBind = false;
   duringBind = undefined;
   throwOnArchive = false;
   rowsAtCleanup = [];
});

afterEach(async () => {
   await disposeTempStorage({ db, root });
});

describe("listing and getting versions", () => {
   it("reads a version's publisher.json without loading it, and reads it again after its package is deleted and published anew", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      const [first] = await svc.activeVersions();
      expect(await svc.publishedManifestOf(first)).toEqual({
         name: PKG,
         version: "1.0.0",
      });
      expect(svc.cache.isLoaded(PKG, "1.0.0")).toBe(true);
      svc.cache.evict(PKG, "1.0.0");
      expect(await svc.publishedManifestOf(first)).toEqual({
         name: PKG,
         version: "1.0.0",
      });
      expect(svc.cache.isLoaded(PKG, "1.0.0")).toBe(false);

      // Deleted, then the same version published again, differently.
      const row = await repo.getPackageByName(ENV_ID, PKG);
      await repo.deletePackage(row!.id);
      svc.forgetPackage(PKG);
      await new VersionStore(envPath).removePackage(PKG);
      const dir = path.join(root, "src", "again");
      writePackageFiles(
         dir,
         {
            "model.malloy": "// again",
         },
         { manifest: { name: PKG, version: "1.0.0", description: "again" } },
      );
      await svc.publish(
         PKG,
         async (staging) => {
            await fs.promises.cp(dir, staging, { recursive: true });
         },
         { sourceLocation: dir, promotion: "on-publish" },
      );
      const [again] = await svc.activeVersions();
      expect((await svc.publishedManifestOf(again))?.description).toBe("again");
   });

   /** Publish `versionId` with a publisher.json carrying `description`. */
   async function publishDescribed(
      svc: VersionService<Loaded>,
      versionId: string,
      description: string,
   ) {
      const dir = path.join(root, "src", `${versionId}-${description}`);
      writePackageFiles(
         dir,
         {
            "model.malloy": `// ${description}`,
         },
         { manifest: { name: PKG, version: versionId, description } },
      );
      await svc.publish(
         PKG,
         async (staging) => {
            await fs.promises.cp(dir, staging, { recursive: true });
         },
         { sourceLocation: dir, promotion: "on-publish" },
      );
      return (await svc.activeVersions()).find(
         (v) => v.versionId === versionId,
      )!;
   }

   it("does not keep a publisher.json read that a delete overtook, so the id published again is read anew", async () => {
      const svc = service();
      const first = await publishDescribed(svc, "1.0.0", "first");
      await publish(svc, "2.0.0");
      // The read gets the old file's text, then waits while 1.0.0 is deleted
      // and published again with other content.
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let reached!: () => void;
      const between = new Promise<void>((resolve) => (reached = resolve));
      let armed = true;
      const readFile = fs.promises.readFile.bind(fs.promises);
      spied(fs.promises, "readFile").mockImplementation((async (
         ...args: Parameters<typeof fs.promises.readFile>
      ) => {
         const text = await readFile(...args);
         if (armed && String(args[0]).endsWith("publisher.json")) {
            armed = false;
            reached();
            await gate;
         }
         return text;
      }) as typeof fs.promises.readFile);
      try {
         const overtaken = svc.publishedManifestOf(first);
         await between;
         await svc.deleteVersion(PKG, "1.0.0");
         const again = await publishDescribed(svc, "1.0.0", "again");
         release();
         expect((await overtaken)?.description).toBe("first");
         expect((await svc.publishedManifestOf(again))?.description).toBe(
            "again",
         );
      } finally {
         release();
      }
   });

   it("drops a version's publisher.json read when it is archived, and reads it again after an unarchive", async () => {
      const svc = service();
      const first = await publishDescribed(svc, "1.0.0", "first");
      await publish(svc, "2.0.0");
      const spy = spied(fs.promises, "readFile");
      const reads = () =>
         spy.mock.calls.filter((call) =>
            String(call[0]).includes(path.join(PKG, "1.0.0", "publisher.json")),
         ).length;
      await svc.publishedManifestOf(first);
      await svc.publishedManifestOf(first);
      expect(reads()).toBe(1);
      await svc.setArchived(PKG, "1.0.0", true);
      await svc.setArchived(PKG, "1.0.0", false);
      expect((await svc.publishedManifestOf(first))?.description).toBe("first");
      expect(reads()).toBe(2);
   });

   it("does not keep a publisher.json read that failed, so the next one tries again", async () => {
      const svc = service();
      const first = await publishDescribed(svc, "1.0.0", "first");
      const file = path.join(envPath, PKG, "1.0.0", "publisher.json");
      const text = fs.readFileSync(file, "utf8");
      fs.rmSync(file);
      expect(await svc.publishedManifestOf(first)).toBeNull();
      fs.writeFileSync(file, text);
      expect((await svc.publishedManifestOf(first))?.description).toBe("first");
   });

   it("lists highest first, archived included, with latest", async () => {
      const svc = service();
      for (const v of ["1.0.0", "2.0.0-rc.1", "1.10.0", "2.0.0"]) {
         await publish(svc, v);
      }
      await svc.setArchived(PKG, "1.0.0", true);
      const listed = await svc.listVersions(PKG);
      expect(listed.latest).toBe("2.0.0");
      expect(listed.versions.map((v) => v.versionId)).toEqual([
         "2.0.0",
         "2.0.0-rc.1",
         "1.10.0",
         "1.0.0",
      ]);
      expect(listed.versions[3].archived).toBe(true);
      expect((await svc.listVersions("plain")).versions).toEqual([]);
   });

   it("gets one version, and refuses a malformed or unknown one", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      expect((await svc.getVersion(PKG, "1.0.0")).versionId).toBe("1.0.0");
      await expectReason(svc.getVersion(PKG, "9.0.0"), "VERSION_NOT_FOUND");
      await expectReason(svc.getVersion(PKG, "one"), "VERSION_ID_INVALID");
      await expectReason(svc.getVersion(PKG, ""), "VERSION_ID_INVALID");
   });
});

describe("archive and unarchive", () => {
   it("archives a version: unloaded, reclaimed, refused on reads, files kept", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      expect(svc.cache.isLoaded(PKG, "1.0.0")).toBe(true);
      log = [];

      const archived = await svc.setArchived(PKG, "1.0.0", true);
      expect(archived.archived).toBe(true);
      expect(svc.cache.isLoaded(PKG, "1.0.0")).toBe(false);
      expect(log).toEqual(["release 1.0.0", "reclaim 1.0.0"]);
      expect(fs.existsSync(path.join(envPath, PKG, "1.0.0"))).toBe(true);
      await expectReason(svc.getLoaded(PKG, "1.0.0"), "VERSION_ARCHIVED");

      // The same state again changes nothing.
      log = [];
      expect((await svc.setArchived(PKG, "1.0.0", true)).archivedAt).toEqual(
         archived.archivedAt,
      );
      expect(log).toEqual([]);
   });

   it("loads a version again when it is unarchived, before a request names it", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      await svc.setArchived(PKG, "1.0.0", true);
      log = [];
      const back = await svc.setArchived(PKG, "1.0.0", false);
      expect(back.archived).toBe(false);
      expect(back.archivedAt).toBeNull();
      // Its destination tables are re-checked before it is back in service.
      expect(log).toEqual(["recheck 1.0.0 archived", "load 1.0.0"]);
      expect(svc.cache.isLoaded(PKG, "1.0.0")).toBe(true);
      // Unarchiving a version in service re-checks nothing.
      log = [];
      await svc.setArchived(PKG, "1.0.0", false);
      expect(log).toEqual(["served 1.0.0"]);
      expect((await svc.getLoaded(PKG, "1.0.0"))!.loaded.versionId).toBe(
         "1.0.0",
      );
   });

   it("refuses to archive latest, the last version in service, and a version that is building", async () => {
      const svc = service();
      await publish(svc, "1.0.0", "explicit");
      await expectReason(
         svc.setArchived(PKG, "1.0.0", true),
         "VERSION_IS_LAST_ACTIVE",
      );
      await publish(svc, "2.0.0");
      await expectReason(
         svc.setArchived(PKG, "2.0.0", true),
         "VERSION_IS_LATEST",
      );
      // latest is refused as latest even while it builds.
      building.add("2.0.0");
      await expectReason(
         svc.setArchived(PKG, "2.0.0", true),
         "VERSION_IS_LATEST",
      );
      building.add("1.0.0");
      await expectReason(
         svc.setArchived(PKG, "1.0.0", true),
         "VERSION_BUILDING",
      );
      expect((await svc.getVersion(PKG, "1.0.0")).archived).toBe(false);
      expect(svc.cache.isLoaded(PKG, "1.0.0")).toBe(true);
      await expectReason(
         svc.setArchived(PKG, "9.0.0", true),
         "VERSION_NOT_FOUND",
      );
   });
});

describe("delete", () => {
   it("deletes a version: unloaded, its row and folder gone, then its cleanup started, its id freed", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      expect(svc.cache.isLoaded(PKG, "1.0.0")).toBe(true);
      log = [];

      const deleted = await svc.deleteVersion(PKG, "1.0.0");
      expect(deleted.packageRemoved).toBe(false);
      expect(deleted.version.versionId).toBe("1.0.0");
      expect(log).toEqual(["release 1.0.0", "cleanup 1.0.0"]);
      // The cleanup (stopping builds, dropping tables) starts once the row
      // is gone, so a refused delete never reaches it.
      expect(await rowsAtCleanup[0]).toBeNull();
      expect(svc.cache.isLoaded(PKG, "1.0.0")).toBe(false);
      expect(fs.existsSync(path.join(envPath, PKG, "1.0.0"))).toBe(false);
      await expectReason(svc.getVersion(PKG, "1.0.0"), "VERSION_NOT_FOUND");
      await expectReason(svc.getLoaded(PKG, "1.0.0"), "VERSION_NOT_FOUND");
      // The rest of the package is untouched.
      expect(await latest()).toBe("2.0.0");
      expect(svc.cache.isLoaded(PKG, "2.0.0")).toBe(true);
      expect(fs.existsSync(path.join(envPath, PKG, "2.0.0"))).toBe(true);

      // The id is free: other content under it publishes, where before the
      // delete it would have been a conflict.
      const again = await publish(svc, "1.0.0", "on-publish", "// changed");
      expect(again.created).toBe(true);
      expect(again.version.contentHash).not.toBe(deleted.version.contentHash);
      expect(
         fs.readFileSync(
            path.join(envPath, PKG, "1.0.0", "model.malloy"),
            "utf8",
         ),
      ).toBe("// changed");
   });

   it("deletes an archived version, which is how its files go", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      await svc.setArchived(PKG, "1.0.0", true);
      expect(fs.existsSync(path.join(envPath, PKG, "1.0.0"))).toBe(true);
      const deleted = await svc.deleteVersion(PKG, "1.0.0");
      expect(deleted.version.archived).toBe(true);
      expect(fs.existsSync(path.join(envPath, PKG, "1.0.0"))).toBe(false);
      expect(
         (await svc.listVersions(PKG)).versions.map((v) => v.versionId),
      ).toEqual(["2.0.0"]);
   });

   it("refuses latest, changing nothing", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      log = [];
      await expectReason(svc.deleteVersion(PKG, "2.0.0"), "VERSION_IS_LATEST");
      expect(log).toEqual([]);
      expect(svc.cache.isLoaded(PKG, "2.0.0")).toBe(true);
      expect(fs.existsSync(path.join(envPath, PKG, "2.0.0"))).toBe(true);
      await expectReason(svc.deleteVersion(PKG, "9.0.0"), "VERSION_NOT_FOUND");
   });

   it("deletes a version that is building, and leaves its cleanup to stop the build", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      building.add("1.0.0");
      log = [];
      await svc.deleteVersion(PKG, "1.0.0");
      expect(log).toEqual(["release 1.0.0", "cleanup 1.0.0"]);
      await expectReason(svc.getVersion(PKG, "1.0.0"), "VERSION_NOT_FOUND");
   });

   it("keeps the last version in service while archived ones remain", async () => {
      // Explicit promotion: no latest.
      const svc = service();
      await publish(svc, "1.0.0", "explicit");
      await publish(svc, "2.0.0", "explicit");
      await svc.setArchived(PKG, "1.0.0", true);
      log = [];
      await expectReason(
         svc.deleteVersion(PKG, "2.0.0"),
         "VERSION_IS_LAST_ACTIVE",
      );
      expect(log).toEqual([]);
      expect((await svc.getVersion(PKG, "2.0.0")).archived).toBe(false);
   });

   it("tells the host the purge is owed when the delete's transaction fails after it, and repeats the delete", async () => {
      const told: Array<boolean | undefined> = [];
      let purged = 0;
      // A registry whose version delete fails after the purge ran, inside
      // the transaction (a later statement or the COMMIT): the purge's rows
      // roll back with it.
      const failingAfterPurge = Object.create(repo) as typeof repo;
      failingAfterPurge.deleteVersion = (envId, pkg, versionId, options) =>
         repo.deleteVersion(
            envId,
            pkg,
            versionId,
            options?.within
               ? {
                    ...options,
                    within: async (tx) => {
                       await options.within!(tx);
                       throw new Error("commit failed");
                    },
                 }
               : options,
         );
      const svc = new VersionService<Loaded>(
         failingAfterPurge,
         ENV_ID,
         new VersionStore(envPath),
         {
            ...host(),
            purgeWithPackageRow: async () => {
               purged++;
            },
            packageRemoved: (_pkg, purgeAttempted) => told.push(purgeAttempted),
         },
      );
      await publish(svc, "1.0.0");
      const deleted = await svc.deleteVersion(PKG, "1.0.0");
      expect(deleted.packageRemoved).toBe(true);
      expect(purged).toBe(1);
      expect(told).toEqual([false]);
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
   });

   it("tells a host that offers no purge on the row's transaction (a Postgres catalog) to clean up after the last version's delete", async () => {
      const told: (boolean | undefined)[] = [];
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         new VersionStore(envPath),
         {
            ...host(),
            purgeWithPackageRow: undefined,
            packageRemoved: (_pkg, purgeAttempted) => told.push(purgeAttempted),
         },
      );
      await publish(svc, "1.0.0");
      const deleted = await svc.deleteVersion(PKG, "1.0.0");
      expect(deleted.packageRemoved).toBe(true);
      expect(told).toEqual([false]);
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
   });

   it("keeps the package when a publish of it starts while its last version's delete runs, and leaves its removal to that publish's end", async () => {
      // A registry whose version delete sees a publish start just before its
      // transaction: after any check the service makes before calling it.
      const publishStarting = Object.create(repo) as typeof repo;
      publishStarting.deleteVersion = (envId, pkg, versionId, options) => {
         (
            svc as unknown as { publishesInFlight: Map<string, number> }
         ).publishesInFlight.set(pkg, 1);
         return repo.deleteVersion(envId, pkg, versionId, options);
      };
      const svc = new VersionService<Loaded>(
         publishStarting,
         ENV_ID,
         new VersionStore(envPath),
         host(),
      );
      await publish(svc, "1.0.0");
      const deleted = await svc.deleteVersion(PKG, "1.0.0");
      expect(deleted.packageRemoved).toBe(false);
      expect(await repo.getPackageByName(ENV_ID, PKG)).not.toBeNull();
      expect(
         (
            svc as unknown as { packagesToRemove: Set<string> }
         ).packagesToRemove.has(PKG),
      ).toBe(true);
   });

   it("keeps a first publish that takes the package lock between a last-version delete's commit and its folder removal", async () => {
      let armed = false;
      const base = host();
      const racing: typeof base = {
         ...base,
         withPackageLock: async (pkg, fn) => {
            if (armed) {
               // The delete committed and is about to take the lock: a first
               // publish of the package gets there first.
               armed = false;
               await publish(svc, "2.0.0");
            }
            return base.withPackageLock(pkg, fn);
         },
      };
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         new VersionStore(envPath),
         racing,
      );
      await publish(svc, "1.0.0");
      armed = true;
      const deleted = await svc.deleteVersion(PKG, "1.0.0");
      expect(deleted.packageRemoved).toBe(false);
      const v2 = await svc.getVersion(PKG, "2.0.0");
      expect(await repo.getPackageByName(ENV_ID, PKG)).not.toBeNull();
      expect(fs.existsSync(path.join(envPath, PKG, v2.dirName))).toBe(true);
   });

   it("deletes the package with its only version", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      log = [];
      const deleted = await svc.deleteVersion(PKG, "1.0.0");
      expect(deleted.packageRemoved).toBe(true);
      expect(log).toEqual(["release 1.0.0", "cleanup 1.0.0", `removed ${PKG}`]);
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      expect(fs.existsSync(path.join(envPath, PKG))).toBe(false);
      expect(await svc.isVersioned(PKG)).toBe(false);
      expect(await svc.latestOf(PKG)).toBeNull();
   });

   it("holds a publish of the same version until the delete has removed the old folder", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      let release!: () => void;
      const held = new Promise<void>((resolve) => (release = resolve));
      // The delete waits, holding the version's lock, before its row goes.
      let reached!: () => void;
      const holdsLock = new Promise<void>((resolve) => (reached = resolve));
      const deleteRow = repo.deleteVersion.bind(repo);
      const spy = spyOn(repo, "deleteVersion").mockImplementation(
         async (...args: Parameters<typeof repo.deleteVersion>) => {
            reached();
            await held;
            return deleteRow(...args);
         },
      );
      const deleting = svc.deleteVersion(PKG, "1.0.0");
      await holdsLock;
      const republishing = publish(svc, "1.0.0", "on-publish", "// new");
      // Time in which a publish that did not wait would go ahead.
      await new Promise((resolve) => setTimeout(resolve, 20));
      release();
      await deleting;
      spy.mockRestore();
      const republished = await republishing;
      expect(republished.created).toBe(true);
      expect(
         fs.readFileSync(
            path.join(envPath, PKG, "1.0.0", "model.malloy"),
            "utf8",
         ),
      ).toBe("// new");
      expect((await svc.getVersion(PKG, "1.0.0")).contentHash).toBe(
         republished.version.contentHash,
      );
   });
});

/** Resolves once a load of `versionId` starts: its publish has placed its folder. */
function loadStarts(versionId: string): Promise<void> {
   return new Promise((resolve) => loadStarted.set(versionId, resolve));
}

describe("deleting the last version while another version publishes", () => {
   it("leaves the package to a publish of another version in flight, which keeps it", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      let release!: () => void;
      heldLoads.set(
         "2.0.0",
         new Promise<void>((resolve) => (release = resolve)),
      );
      const started = loadStarts("2.0.0");
      const publishing = publish(svc, "2.0.0");
      // The publish has placed 2.0.0's folder and reached its compile.
      await started;
      expect(fs.existsSync(path.join(envPath, PKG, "2.0.0"))).toBe(true);

      const deleted = await svc.deleteVersion(PKG, "1.0.0");
      expect(deleted.packageRemoved).toBe(false);
      // Its own folder went; the publish's folder and the package row stay.
      expect(fs.existsSync(path.join(envPath, PKG, "1.0.0"))).toBe(false);
      expect(fs.existsSync(path.join(envPath, PKG, "2.0.0"))).toBe(true);
      expect(await repo.getPackageByName(ENV_ID, PKG)).not.toBeNull();

      release();
      const published = await publishing;
      expect(published.created).toBe(true);
      expect(await repo.getPackageByName(ENV_ID, PKG)).not.toBeNull();
      expect(
         (await svc.listVersions(PKG)).versions.map((v) => v.versionId),
      ).toEqual(["2.0.0"]);
      expect(log).not.toContain(`removed ${PKG}`);
   });

   it("deletes the package once that publish fails, leaving no package with no version", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      let release!: () => void;
      heldLoads.set(
         "2.0.0",
         new Promise<void>((resolve) => (release = resolve)),
      );
      failLoad.add("2.0.0");
      const started = loadStarts("2.0.0");
      const publishing = publish(svc, "2.0.0");
      await started;

      expect((await svc.deleteVersion(PKG, "1.0.0")).packageRemoved).toBe(
         false,
      );
      release();
      await expect(publishing).rejects.toThrow("cannot load 2.0.0");
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      expect(fs.existsSync(path.join(envPath, PKG))).toBe(false);
      expect(log).toContain(`removed ${PKG}`);
   });
});

describe("manifest binding", () => {
   it("binds a loaded version in place, and clears it with null", async () => {
      const svc = service();
      const { loaded } = await publish(svc, "1.0.0");
      expect(await svc.setManifest(PKG, "1.0.0", "gs://m/1.json")).toBe(loaded);
      expect(loaded.manifest).toBe("gs://m/1.json");
      expect((await svc.getVersion(PKG, "1.0.0")).manifestPath).toBe(
         "gs://m/1.json",
      );
      await svc.setManifest(PKG, "1.0.0", null);
      expect(loaded.manifest).toBeNull();
   });

   it("loads a version that is not loaded, bound from the row just written", async () => {
      await publish(service(), "1.0.0");
      const restarted = service();
      const loaded = await restarted.setManifest(PKG, "1.0.0", "s3://m.json");
      expect(loaded.manifest).toBe("s3://m.json");
      expect(log).not.toContain("bind 1.0.0 s3://m.json");
   });

   it("refuses an archived version before writing anything", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      await svc.setArchived(PKG, "1.0.0", true);
      await expectReason(
         svc.setManifest(PKG, "1.0.0", "gs://m/late.json"),
         "VERSION_ARCHIVED",
      );
      expect((await svc.getVersion(PKG, "1.0.0")).manifestPath).toBeNull();
   });
});

describe("moving latest", () => {
   it("moves latest to an existing version, loading it first, and stamps both sides", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      svc.cache.evict(PKG, "1.0.0");
      log = [];

      const moved = await svc.setLatest(PKG, "1.0.0");
      expect(moved.versionId).toBe("1.0.0");
      expect(moved.promotedAt).toBeInstanceOf(Date);
      expect(await latest()).toBe("1.0.0");
      expect((await svc.getVersion(PKG, "2.0.0")).demotedAt).toBeInstanceOf(
         Date,
      );
      // Loaded before the move; its load reports it served, and the move
      // reports it served as latest. The load's report reads `latest` on its
      // own, so it may land either side of the move's.
      expect(log[0]).toBe("load 1.0.0");
      expect(log.slice(1).sort()).toEqual([
         "served 1.0.0",
         "served 1.0.0 latest",
      ]);
   });

   it("reports the copy that serves when it moves, not one a re-check replaced while it waited", async () => {
      const h = host();
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         new VersionStore(envPath),
         h,
      );
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      const replacement: Loaded = { versionId: "1.0.0", manifest: "swapped" };
      const reported: Loaded[] = [];
      h.onVersionLoaded = (_pkg, loaded, isLatest) => {
         if (isLatest) reported.push(loaded);
      };
      // A re-check holding the package lock swaps a fresh copy in before
      // the move gets the lock.
      const lock = h.withPackageLock;
      let swap = true;
      h.withPackageLock = (packageName, fn) => {
         if (swap) {
            swap = false;
            svc.cache.evict(PKG, "1.0.0");
            svc.cache.put(PKG, "1.0.0", replacement);
         }
         return lock(packageName, fn);
      };

      await svc.setLatest(PKG, "1.0.0");
      expect(reported).toHaveLength(1);
      expect(reported[0]).toBe(replacement);
   });

   it("leaves latest where it was when the target cannot load", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      svc.cache.evict(PKG, "1.0.0");
      failLoad.add("1.0.0");
      await expect(svc.setLatest(PKG, "1.0.0")).rejects.toThrow("cannot load");
      expect(await latest()).toBe("2.0.0");
   });

   it("refuses an unknown, archived or malformed target", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      await svc.setArchived(PKG, "1.0.0", true);
      await expectReason(svc.setLatest(PKG, "3.0.0"), "VERSION_NOT_FOUND");
      await expectReason(svc.setLatest(PKG, "1.0.0"), "VERSION_ARCHIVED");
      await expectReason(svc.setLatest(PKG, undefined), "VERSION_ID_INVALID");
      expect(await latest()).toBe("2.0.0");
   });

   it("is a pointer, not a pin: the next publish still advances it", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      await svc.setLatest(PKG, "1.0.0");
      await publish(svc, "3.0.0");
      expect(await latest()).toBe("3.0.0");
   });
});

/** Hold the next load of `versionId` until the returned function is called. */
function holdLoad(versionId: string): () => void {
   let release!: () => void;
   heldLoads.set(
      versionId,
      new Promise<void>((resolve) => {
         release = resolve;
      }),
   );
   return () => {
      heldLoads.delete(versionId);
      release();
   };
}

const tick = () => new Promise((resolve) => setTimeout(resolve, 5));

describe("lifecycle races and failures", () => {
   it("a version unloaded while its load is being reported never reports itself served", async () => {
      await publish(service(), "1.0.0");
      await publish(service(), "2.0.0");
      const svc = service();
      log = [];
      // Hold the read of `latest` the report makes once the load is cached.
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let reached!: () => void;
      const reporting = new Promise<void>((resolve) => (reached = resolve));
      let armed = false;
      const read = svc.latestOf.bind(svc);
      const spy = spyOn(svc, "latestOf").mockImplementation(
         async (packageName: string) => {
            if (armed) {
               armed = false;
               reached();
               await gate;
            }
            return read(packageName);
         },
      );
      try {
         const releaseLoad = holdLoad("1.0.0");
         const started = loadStarts("1.0.0");
         const loading = svc.getLoaded(PKG, "1.0.0");
         await started;
         armed = true;
         releaseLoad();
         await loading;
         await reporting;
         // Unloaded while the report waits.
         svc.cache.evict(PKG, "1.0.0");
         release();
         await tick();
      } finally {
         release();
         spy.mockRestore();
      }
      expect(log.filter((line) => line.startsWith("served"))).toEqual([]);
   });

   it("a manifest set while the version is loading binds the load, not just the row", async () => {
      await publish(service(), "1.0.0");
      const restarted = service();
      const release = holdLoad("1.0.0");
      const started = loadStarts("1.0.0");
      // A read starts loading the version from the row (no manifest)...
      const read = restarted.getLoaded(PKG, "1.0.0");
      await started;
      // ...and a rebind lands while it runs, joining that load.
      let joined!: () => void;
      const joining = new Promise<void>((resolve) => (joined = resolve));
      const get = restarted.cache.get.bind(restarted.cache);
      spyOn(restarted.cache, "get").mockImplementation((pkg, versionId) => {
         if (restarted.cache.isLoading(pkg, versionId)) joined();
         return get(pkg, versionId);
      });
      const bound = restarted.setManifest(PKG, "1.0.0", "gs://m/new.json");
      await joining;
      release();
      const loaded = await bound;
      expect(loaded.manifest).toBe("gs://m/new.json");
      expect((await read)!.loaded).toBe(loaded);
      expect((await restarted.getVersion(PKG, "1.0.0")).manifestPath).toBe(
         "gs://m/new.json",
      );
   });

   it("puts the manifest row back when the bind fails", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await svc.setManifest(PKG, "1.0.0", "gs://m/old.json");
      failBind = true;
      await expect(
         svc.setManifest(PKG, "1.0.0", "gs://m/new.json"),
      ).rejects.toThrow("bind failed");
      expect((await svc.getVersion(PKG, "1.0.0")).manifestPath).toBe(
         "gs://m/old.json",
      );
   });

   /** 1.0.0 and 2.0.0 published, and a new service whose load of 1.0.0 is held and will fail. */
   async function failingLoad() {
      await publish(service(), "1.0.0");
      await publish(service(), "2.0.0");
      failLoad.add("1.0.0");
      return { svc: service(), release: holdLoad("1.0.0") };
   }

   it("a load that fails because its version was deleted answers 404, before the delete has even finished", async () => {
      const { svc, release } = await failingLoad();
      const started = loadStarts("1.0.0");
      const read = svc.getLoaded(PKG, "1.0.0");
      await started;
      // The row is gone and the folder is going: what requests share still
      // lists the version.
      let finish!: () => void;
      const held = new Promise<void>((resolve) => (finish = resolve));
      let removing!: () => void;
      const reached = new Promise<void>((resolve) => (removing = resolve));
      const remove = VersionStore.prototype.remove;
      spied(VersionStore.prototype, "remove").mockImplementation(
         async function (
            this: VersionStore,
            ...args: Parameters<typeof remove>
         ) {
            removing();
            await held;
            return remove.apply(this, args);
         },
      );
      const deleting = svc.deleteVersion(PKG, "1.0.0");
      await reached;
      release();
      await expectReason(read, "VERSION_NOT_FOUND");
      finish();
      await deleting;
   });

   it("a load that fails because its version was archived answers 410", async () => {
      const { svc, release } = await failingLoad();
      const started = loadStarts("1.0.0");
      const read = svc.getLoaded(PKG, "1.0.0");
      await started;
      await svc.setArchived(PKG, "1.0.0", true);
      release();
      await expectReason(read, "VERSION_ARCHIVED");
   });

   it("a request for latest whose version was replaced and deleted under it answers the new latest", async () => {
      await publish(service(), "1.0.0");
      failLoad.add("1.0.0");
      const release = holdLoad("1.0.0");
      const svc = service();
      const started = loadStarts("1.0.0");
      const read = svc.getLoaded(PKG);
      await started;
      await publish(svc, "2.0.0");
      await svc.deleteVersion(PKG, "1.0.0");
      release();
      expect((await read)?.loaded.versionId).toBe("2.0.0");
   });

   it("a load that fails because its version was deleted serves the one published under its id since", async () => {
      const { svc, release } = await failingLoad();
      const started = loadStarts("1.0.0");
      const read = svc.getLoaded(PKG, "1.0.0");
      await started;
      await svc.deleteVersion(PKG, "1.0.0");
      heldLoads.delete("1.0.0");
      failLoad.delete("1.0.0");
      const again = await publish(svc, "1.0.0", "on-publish", "// again");
      // Only the first load fails: it is let go once the new one is served.
      failLoad.add("1.0.0");
      release();
      expect((await read)?.version.contentHash).toBe(again.version.contentHash);
   });

   it("a load that fails for its own reason keeps its error, an unload under it or not", async () => {
      const { svc, release } = await failingLoad();
      const started = loadStarts("1.0.0");
      const read = svc.getLoaded(PKG, "1.0.0");
      await started;
      svc.cache.evict(PKG, "1.0.0");
      release();
      await expect(read).rejects.toThrow("cannot load 1.0.0");
      await expect(svc.getLoaded(PKG, "1.0.0")).rejects.toThrow(
         "cannot load 1.0.0",
      );
   });

   it("a latest move whose load fails because its version was deleted answers 404", async () => {
      const { svc, release } = await failingLoad();
      const started = loadStarts("1.0.0");
      const move = svc.setLatest(PKG, "1.0.0");
      await started;
      await svc.deleteVersion(PKG, "1.0.0");
      release();
      await expectReason(move, "VERSION_NOT_FOUND");
      expect(await latest()).toBe("2.0.0");
   });

   it("a latest move overtaken by an archive answers 410, not 500", async () => {
      await publish(service(), "1.0.0");
      await publish(service(), "2.0.0");
      const svc = service();
      const release = holdLoad("1.0.0");
      const started = loadStarts("1.0.0");
      const move = svc.setLatest(PKG, "1.0.0");
      await started;
      await svc.setArchived(PKG, "1.0.0", true);
      release();
      await expectReason(move, "VERSION_ARCHIVED");
      expect(await latest()).toBe("2.0.0");
   });

   it("never archives a version that is building, whichever it is", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      await publish(svc, "3.0.0");
      building.add("1.0.0");
      await expectReason(
         svc.setArchived(PKG, "1.0.0", true),
         "VERSION_BUILDING",
      );
      building.add("3.0.0");
      await expectReason(
         svc.setArchived(PKG, "3.0.0", true),
         "VERSION_IS_LATEST",
      );
   });

   // A version's locks are fields of its slot (SD-Q14): a request for a
   // version that does not exist is refused before it asks for one.
   it("takes no lock for a version that does not exist", async () => {
      const base = host();
      const locked: string[] = [];
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         new VersionStore(envPath),
         {
            ...base,
            versionSlotLock: (pkg, versionId, kind) => {
               locked.push(versionId);
               return base.versionSlotLock(pkg, versionId, kind);
            },
         },
      );
      await publish(svc, "1.0.0");
      for (let i = 0; i < 20; i++) {
         await expectReason(
            svc.setArchived(PKG, `9.9.${i}`, true),
            "VERSION_NOT_FOUND",
         );
         await expectReason(
            svc.setManifest(PKG, `9.8.${i}`, null),
            "VERSION_NOT_FOUND",
         );
      }
      expect(locked.filter((v) => v.startsWith("9."))).toEqual([]);
   });

   it("archiving an archived version again unloads anything of it that is loaded", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      await svc.setArchived(PKG, "1.0.0", true);
      // Something put it back in the cache behind the registry's back.
      svc.cache.put(PKG, "1.0.0", { versionId: "1.0.0", manifest: null });
      await svc.setArchived(PKG, "1.0.0", true);
      expect(svc.cache.isLoaded(PKG, "1.0.0")).toBe(false);
   });

   it("keeps a committed archive when starting the reclaim throws", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      throwOnArchive = true;
      const archived = await svc.setArchived(PKG, "1.0.0", true);
      expect(archived.archived).toBe(true);
   });

   it("never loads an archived version, whatever a caller checked first", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      await svc.setArchived(PKG, "1.0.0", true);
      await expectReason(svc.cache.get(PKG, "1.0.0"), "VERSION_ARCHIVED");
   });

   it("answers missing files that cannot be fetched again with a 424 error", async () => {
      await publish(service(), "1.0.0");
      fs.rmSync(path.join(envPath, PKG, "1.0.0"), { recursive: true });
      fs.rmSync(path.join(root, "src", "1.0.0"), { recursive: true });
      const error = await service()
         .getLoaded(PKG)
         .catch((err: unknown) => err);
      expect(error).toBeInstanceOf(VersionFilesMissingError);
      expect(
         internalErrorToHttpError(error as Error, { log: false }).status,
      ).toBe(424);
   });
});

describe("the registry records requests read", () => {
   /** Counts the registry reads `fn` makes. */
   async function readsDuring(fn: () => Promise<unknown>): Promise<number> {
      const methods = [
         "getPackageByName",
         "listVersions",
         "getVersion",
         "hasVersions",
      ] as const;
      let reads = 0;
      const spies = methods.map((method) => {
         const original = (repo[method] as (...a: unknown[]) => unknown).bind(
            repo,
         );
         return spyOn(repo, method).mockImplementation(((
            ...args: unknown[]
         ) => {
            reads++;
            return original(...args);
         }) as never);
      });
      try {
         await fn();
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
      return reads;
   }

   it("serves requests from the package's records, read once", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      const requests = async () => {
         expect((await svc.resolve(PKG))!.versionId).toBe("2.0.0");
         expect((await svc.resolve(PKG, "latest"))!.versionId).toBe("2.0.0");
         expect((await svc.resolve(PKG, "1.0.0"))!.versionId).toBe("1.0.0");
         expect((await svc.getLoaded(PKG, "1.0.0"))!.version.versionId).toBe(
            "1.0.0",
         );
         expect(await svc.isVersioned(PKG)).toBe(true);
         expect(await svc.latestOf(PKG)).toBe("2.0.0");
         expect(await svc.packageDescriptionOf(PKG)).toBeNull();
         expect(await svc.pinnableVersion(PKG, "1.0.0")).toBe("1.0.0");
      };
      // The first requests read the package's row and its versions...
      expect(await readsDuring(requests)).toBe(2);
      // ...and later ones read nothing.
      expect(await readsDuring(requests)).toBe(0);
   });

   it("reads them again after every write, so no request sees what a write replaced", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      expect((await svc.resolve(PKG))!.versionId).toBe("2.0.0");

      await svc.setLatest(PKG, "1.0.0");
      expect((await svc.resolve(PKG))!.versionId).toBe("1.0.0");

      await svc.setArchived(PKG, "2.0.0", true);
      await expectReason(svc.resolve(PKG, "2.0.0"), "VERSION_ARCHIVED");
      await svc.setArchived(PKG, "2.0.0", false);
      expect((await svc.resolve(PKG, "2.0.0"))!.archived).toBe(false);

      await svc.setManifest(PKG, "1.0.0", "gs://m/one.json");
      expect((await svc.resolve(PKG, "1.0.0"))!.manifestPath).toBe(
         "gs://m/one.json",
      );

      // Setting the package's description is a write too (this host does not
      // store it): the next request reads the records again.
      await svc.packageDescriptionOf(PKG);
      await svc.setPackageDescription(PKG, "the sales package");
      expect(await readsDuring(() => svc.packageDescriptionOf(PKG))).toBe(2);

      // Under on-publish a higher version takes `latest`.
      await publish(svc, "3.0.0");
      expect((await svc.resolve(PKG))!.versionId).toBe("3.0.0");
      expect((await svc.resolve(PKG, "3.0.0"))!.versionId).toBe("3.0.0");
   });

   it("does not keep a read that a write overtook", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0");
      svc.forgetPackage(PKG);
      // A request reads the package's row, then waits while `latest` moves.
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let reached!: () => void;
      const between = new Promise<void>((resolve) => (reached = resolve));
      let armed = true;
      const read = repo.getPackageByName.bind(repo);
      const spy = spyOn(repo, "getPackageByName").mockImplementation(
         async (...args: Parameters<typeof repo.getPackageByName>) => {
            const row = await read(...args);
            if (armed) {
               armed = false;
               reached();
               await gate;
            }
            return row;
         },
      );
      try {
         const overtaken = svc.resolve(PKG);
         await between;
         await svc.setLatest(PKG, "1.0.0");
         release();
         // It answers as it would have just before the move...
         expect((await overtaken)!.versionId).toBe("2.0.0");
         // ...without putting back the `latest` it read: the loaded `latest`
         // (what the SPA routes and the embedding sync peek at) is still the
         // one the move loaded, not the unloaded 2.0.0.
         expect(svc.peekLatestLoaded(PKG)).toBeDefined();
      } finally {
         release();
         spy.mockRestore();
      }
      // ...and the next request reads the move.
      expect((await svc.resolve(PKG))!.versionId).toBe("1.0.0");
   });

   it("keeps nothing for a package with no versions, and forgets a deleted package", async () => {
      const svc = service();
      expect(
         await readsDuring(async () => {
            expect(await svc.resolve("plain")).toBeNull();
            expect(await svc.resolve("plain")).toBeNull();
         }),
      ).toBe(4);

      await publish(svc, "1.0.0");
      expect((await svc.resolve(PKG))!.versionId).toBe("1.0.0");
      const row = await repo.getPackageByName(ENV_ID, PKG);
      await repo.deletePackage(row!.id);
      svc.forgetPackage(PKG);
      expect(await svc.resolve(PKG)).toBeNull();
      await expectReason(svc.resolve(PKG, "1.0.0"), "VERSION_NOT_FOUND");
   });

   it("takes `latest` where a request may name a version, never where it must", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      await expectReason(svc.setLatest(PKG, "latest"), "VERSION_ID_INVALID");
      await expectReason(
         svc.setArchived(PKG, "latest", true),
         "VERSION_ID_INVALID",
      );
      await expectReason(svc.getVersion(PKG, "latest"), "VERSION_ID_INVALID");
   });
});

describe("a same-version publish whose load runs out of time after it recorded a new manifest", () => {
   it("says the manifest location stays recorded, not that nothing was committed", async () => {
      await publish(service(), "1.0.0");
      // A server that has not loaded the version: the publish's load runs
      // after the row is written.
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         new VersionStore(envPath),
         {
            ...host(),
            loadVersion: async () => {
               throw new PackageLoadTimeoutError(
                  PKG,
                  "compiling",
                  "packageLoad.jobTimeoutMs",
                  240_000,
               );
            },
         },
      );
      const dir = path.join(root, "src", "1.0.0");
      const failure = await svc
         .publish(
            PKG,
            async (staging) => {
               await fs.promises.cp(dir, staging, { recursive: true });
            },
            {
               sourceLocation: dir,
               promotion: "on-publish",
               manifestLocation: "gs://bucket/build-3/manifest.json",
            },
         )
         .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      const message = (failure as Error).message;
      expect(message).not.toContain("and nothing was committed");
      expect(message).toContain("gs://bucket/build-3/manifest.json");
      expect(message).toContain("[package-load-timeout]");
      const row = await repo.getVersion(ENV_ID, PKG, "1.0.0");
      expect(row?.manifestPath).toBe("gs://bucket/build-3/manifest.json");
   });
});

describe("a publish of a new version that rolls back", () => {
   it("tells the host, so a mark its load set (host-owned) does not outlive it", async () => {
      const rolledBack: string[] = [];
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         new VersionStore(envPath),
         {
            ...host(),
            publishRolledBack: (pkg, versionId) =>
               rolledBack.push(`${pkg}@${versionId}`),
         },
      );
      await publish(svc, "1.0.0");
      expect(rolledBack).toEqual([]);
      failLoad.add("2.0.0");
      await expect(publish(svc, "2.0.0")).rejects.toThrow("cannot load 2.0.0");
      expect(rolledBack).toEqual([`${PKG}@2.0.0`]);
   });
});

describe("deleting the last version while a publish that is then cancelled", () => {
   it("deletes the package once the cancelled publish settles, though its lock wait would be cancelled with it", async () => {
      const lock = new Lock("package", PKG);
      // The package lock as the environment takes it: a cancelled load's
      // wait for it ends at once.
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         new VersionStore(envPath),
         {
            ...host(),
            withPackageLock: (_pkg, fn) =>
               runExclusiveUnlessAborted(
                  lock,
                  "waiting for the package lock",
                  fn,
               ),
         },
      );
      await publish(svc, "1.0.0");
      let release!: () => void;
      heldLoads.set(
         "2.0.0",
         new Promise<void>((resolve) => (release = resolve)),
      );
      const started = loadStarts("2.0.0");
      const disconnect = new AbortController();
      const dir = path.join(root, "src", "2.0.0");
      writePackageFiles(
         dir,
         { "model.malloy": "// 2.0.0" },
         { manifest: { name: PKG, version: "2.0.0" } },
      );
      const publishing = withPackageLoadDeadline(
         PKG,
         () =>
            svc.publish(
               PKG,
               async (staging) => {
                  await fs.promises.cp(dir, staging, { recursive: true });
               },
               { sourceLocation: dir, promotion: "on-publish" },
            ),
         { disconnect: disconnect.signal, startedAt: performance.now() },
      );
      await started;
      expect((await svc.deleteVersion(PKG, "1.0.0")).packageRemoved).toBe(
         false,
      );
      // The client goes; the publish fails at its commit check and settles.
      disconnect.abort(new Error("client disconnected"));
      release();
      await expect(publishing).rejects.toThrow("client disconnected");
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      expect(log).toContain(`removed ${PKG}`);
   });
});

describe("versions being published", () => {
   it("are listed from staging until the publish settles, committed or refused", async () => {
      const svc = service();
      let release!: () => void;
      heldLoads.set(
         "1.0.0",
         new Promise<void>((resolve) => {
            release = resolve;
         }),
      );
      const published = publish(svc, "1.0.0");
      while (svc.publishingVersions().length === 0) {
         await new Promise((resolve) => setTimeout(resolve, 5));
      }
      expect(svc.publishingVersions()).toEqual([
         { packageName: PKG, versionId: "1.0.0" },
      ]);
      release();
      await published;
      expect(svc.publishingVersions()).toEqual([]);

      failLoad.add("2.0.0");
      await publish(svc, "2.0.0").catch(() => undefined);
      expect(svc.publishingVersions()).toEqual([]);
   });

   it("run inside the host's trackPublish, download included", async () => {
      const tracked: string[] = [];
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         new VersionStore(envPath),
         {
            ...host(),
            trackPublish: async (packageName, fn) => {
               tracked.push(`start ${packageName}`);
               try {
                  return await fn();
               } finally {
                  tracked.push(`end ${packageName}`);
               }
            },
            onVersionLoaded: (_pkg, loaded) =>
               tracked.push(`served ${loaded.versionId}`),
         },
      );
      const dir = path.join(root, "src", "1.0.0");
      writePackageFiles(dir, {}, { manifest: { name: PKG, version: "1.0.0" } });
      await svc.publish(
         PKG,
         async (staging) => {
            tracked.push("download");
            await fs.promises.cp(dir, staging, { recursive: true });
         },
         { sourceLocation: dir, promotion: "on-publish" },
      );
      expect(tracked).toEqual([
         `start ${PKG}`,
         "download",
         "served 1.0.0",
         `end ${PKG}`,
      ]);
   });
});

describe("a same-version publish that binds a new manifest", () => {
   it("finishes the bind once its row is written, though its client goes away", async () => {
      const svc = service();
      await publish(svc, "1.0.0");
      const dir = path.join(root, "src", "1.0.0");
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      // The client goes while the bind recompiles, after the row is written.
      duringBind = async () => {
         disconnect.abort(gone);
         await new Promise((r) => setTimeout(r, 100));
      };
      const result = await withPackageLoadDeadline(
         PKG,
         () =>
            svc.publish(
               PKG,
               async (staging) => {
                  await fs.promises.cp(dir, staging, { recursive: true });
               },
               {
                  sourceLocation: dir,
                  promotion: "on-publish",
                  manifestLocation: "gs://bucket/build-2/manifest.json",
               },
            ),
         { disconnect: disconnect.signal, startedAt: performance.now() },
      );
      expect(result.created).toBe(false);
      // The row and what serves agree.
      const row = await repo.getVersion(ENV_ID, PKG, "1.0.0");
      expect(row?.manifestPath).toBe("gs://bucket/build-2/manifest.json");
      expect(result.loaded.manifest).toBe("gs://bucket/build-2/manifest.json");
   });
});

/**
 * A service over the registry with nothing loaded, whose host records a
 * contract location (put back by what it returns) and holds the first load
 * until the test releases it, noting the location each load read.
 */
function coldServiceWithContract() {
   const state = {
      contract: "c0",
      contractAtLoad: [] as string[],
      releaseLoad: () => {},
   };
   const held = new Promise<void>((r) => (state.releaseLoad = r));
   let started!: () => void;
   const loadStarted = new Promise<void>((r) => (started = r));
   const base = host();
   let first = true;
   const svc = new VersionService<Loaded>(
      repo,
      ENV_ID,
      new VersionStore(envPath),
      {
         ...base,
         loadVersion: async (pkg, dir, version) => {
            state.contractAtLoad.push(state.contract);
            if (first) {
               first = false;
               started();
               await held;
            }
            return base.loadVersion(pkg, dir, version);
         },
         recordContractLocation: async (_pkg, _version, location) => {
            const previous = state.contract;
            state.contract = location;
            return {
               restore: async () => {
                  state.contract = previous;
               },
               sameContract: () => false,
            };
         },
      },
   );
   return { svc, state, loadStarted };
}

describe("a manifest bind that names a contract location and is cancelled", () => {
   it("does not keep the shared load it started against the location it put back", async () => {
      await publish(service(), "1.0.0");
      const { svc, state, loadStarted } = coldServiceWithContract();
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const binding = withPackageLoadDeadline(
         PKG,
         () =>
            svc.setManifest(PKG, "1.0.0", "gs://m/1.json", { location: "c1" }),
         { disconnect: disconnect.signal, startedAt: performance.now() },
      );
      await loadStarted;
      disconnect.abort(gone);
      await expect(binding).rejects.toBe(gone);
      expect(state.contract).toBe("c0");
      // The shared load, read against c1, finishes after the put-back.
      state.releaseLoad();
      await new Promise((r) => setTimeout(r, 20));
      // The next read loads the version again, against the restored c0.
      const read = await svc.getLoaded(PKG, "1.0.0");
      expect(read?.loaded.versionId).toBe("1.0.0");
      expect(state.contractAtLoad).toEqual(["c1", "c0"]);
   });
});

describe("a placement that names a contract location and is cancelled", () => {
   it("does not keep the shared load it started against the location it put back", async () => {
      await publish(service(), "1.0.0");
      // Cold: a fresh service over the same registry has nothing loaded.
      let contract = "c0";
      const contractAtLoad: string[] = [];
      let releaseLoad!: () => void;
      const held = new Promise<void>((r) => (releaseLoad = r));
      let started!: () => void;
      const loadStarted = new Promise<void>((r) => (started = r));
      const base = host();
      let first = true;
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         new VersionStore(envPath),
         {
            ...base,
            loadVersion: async (pkg, dir, version) => {
               contractAtLoad.push(contract);
               if (first) {
                  first = false;
                  started();
                  await held;
               }
               return base.loadVersion(pkg, dir, version);
            },
            recordContractLocation: async (_pkg, _version, location) => {
               const previous = contract;
               contract = location;
               return {
                  restore: async () => {
                     contract = previous;
                  },
                  sameContract: () => false,
               };
            },
         },
      );
      const dir = path.join(root, "src", "1.0.0");
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const placement = withPackageLoadDeadline(
         PKG,
         () =>
            svc.publish(
               PKG,
               async (staging) => {
                  await fs.promises.cp(dir, staging, { recursive: true });
               },
               {
                  sourceLocation: dir,
                  promotion: "on-publish",
                  contract: { location: "c1" },
               },
            ),
         { disconnect: disconnect.signal, startedAt: performance.now() },
      );
      await loadStarted;
      disconnect.abort(gone);
      await expect(placement).rejects.toBe(gone);
      expect(contract).toBe("c0");
      // The shared load, read against c1, finishes after the put-back.
      releaseLoad();
      await new Promise((r) => setTimeout(r, 20));
      // The next read loads the version again, against the restored c0.
      const read = await svc.getLoaded(PKG, "1.0.0");
      expect(read?.loaded.versionId).toBe("1.0.0");
      expect(contractAtLoad).toEqual(["c1", "c0"]);
   });
});

describe("version transition logs", () => {
   it("logs one info line per publish, archive, unarchive, latest move and delete", async () => {
      const info = spied(logger, "info").mockImplementation(() => logger);
      const svc = service();
      await publish(svc, "1.0.0");
      await publish(svc, "2.0.0", "explicit");
      await svc.setLatest(PKG, "2.0.0");
      await svc.setArchived(PKG, "1.0.0", true);
      await svc.setArchived(PKG, "1.0.0", false);
      // Already in service: no change, so no line.
      await svc.setArchived(PKG, "1.0.0", false);
      await svc.setLatest(PKG, "1.0.0");
      await svc.deleteVersion(PKG, "2.0.0");
      const transitions = (
         info.mock.calls as unknown as [string, Record<string, unknown>][]
      ).filter(([message]) => message.startsWith("Package "));
      expect(transitions).toEqual([
         [
            "Package version published",
            {
               packageName: PKG,
               versionId: "1.0.0",
               created: true,
               latest: true,
            },
         ],
         [
            "Package version published",
            {
               packageName: PKG,
               versionId: "2.0.0",
               created: true,
               latest: false,
            },
         ],
         ["Package latest moved", { packageName: PKG, versionId: "2.0.0" }],
         ["Package version archived", { packageName: PKG, versionId: "1.0.0" }],
         [
            "Package version unarchived",
            { packageName: PKG, versionId: "1.0.0" },
         ],
         ["Package latest moved", { packageName: PKG, versionId: "1.0.0" }],
         [
            "Package version deleted",
            { packageName: PKG, versionId: "2.0.0", packageRemoved: false },
         ],
      ]);
   });
});
