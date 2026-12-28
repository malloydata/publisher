// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import {
   PackageNotFoundError,
   PackageVersionError,
   type PackageVersionErrorReason,
} from "../../errors";
import { NewVersion } from "../DatabaseInterface";
import { locks } from "../../service/locks";
import { DuckDBConnection, isUniqueViolation } from "./DuckDBConnection";
import { createDuckDBRepository } from "./DuckDBRepository";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../DatabaseInterface";
import { initializeSchema } from "./schema";
import type { CatalogDriver } from "../catalog_driver";
import { openSpecCatalog, SPEC_BACKEND } from "../../test_helpers/spec_catalog";
import { forgetMigrationLedger } from "../../test_helpers/pre_ledger_store";

// The embedded store's own cases, skipped when the run's catalog is Postgres.
const duckdbOnly = SPEC_BACKEND === "postgres" ? it.skip : it;

const ENV_ID = "env-1";
const PKG = "sales";

const dbs: { close: () => Promise<void> }[] = [];

afterEach(async () => {
   while (dbs.length) await dbs.pop()!.close();
});

async function freshDb(): Promise<DuckDBConnection> {
   const db = new DuckDBConnection(":memory:");
   dbs.push(db);
   await db.initialize();
   return db;
}

/** A registry with one environment and one package row, as a publish leaves it. */
async function freshRepo(): Promise<{
   db: CatalogDriver;
   repo: ResourceRepository;
   packageId: string;
}> {
   // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
   const catalog = await openSpecCatalog();
   dbs.push(catalog);
   const db = catalog.db;
   const repo = createDuckDBRepository(db);
   await db.run(
      `INSERT INTO environments (id, name, path, created_at, updated_at)
       VALUES (?, 'env', '/env', now(), now())`,
      [ENV_ID],
   );
   const pkg = await repo.createPackage({
      environmentId: ENV_ID,
      name: PKG,
   });
   return { db, repo, packageId: pkg.id };
}

function newVersion(versionId: string, extra: Partial<NewVersion> = {}) {
   return {
      versionId,
      environmentId: ENV_ID,
      packageName: PKG,
      dirName: versionId.replace(/\+/g, "_"),
      contentHash: `hash-${versionId}`,
      sourceLocation: `/src/${versionId}`,
      manifestPath: null,
      description: `release ${versionId}`,
      ...extra,
   };
}

const always = () => true;
const never = () => false;

async function latestOf(repo: ResourceRepository): Promise<string | null> {
   const pkg = await repo.getPackageByName(ENV_ID, PKG);
   return pkg?.latestVersion ?? null;
}

async function expectReason(
   promise: Promise<unknown>,
   reason: PackageVersionErrorReason,
): Promise<void> {
   const error = await promise.then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeInstanceOf(PackageVersionError);
   expect((error as PackageVersionError).reason).toBe(reason);
}

describe("DuckDBConnection.transaction", () => {
   it("commits every statement together", async () => {
      const db = await freshDb();
      await db.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      const result = await db.transaction(async (tx) => {
         await tx.run("INSERT INTO t VALUES (1)");
         await tx.run("INSERT INTO t VALUES (2)");
         return (await tx.all<{ id: number }>("SELECT id FROM t")).length;
      });
      expect(result).toBe(2);
      expect(await db.all("SELECT id FROM t")).toHaveLength(2);
   });

   it("rolls back everything when the callback throws, and rethrows it", async () => {
      const db = await freshDb();
      await db.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      const boom = new Error("boom");
      const error = await db
         .transaction(async (tx) => {
            await tx.run("INSERT INTO t VALUES (1)");
            throw boom;
         })
         .catch((err: unknown) => err);
      expect(error).toBe(boom);
      expect(await db.all("SELECT id FROM t")).toHaveLength(0);
   });

   it("rolls back when a statement fails, and the connection stays usable", async () => {
      const db = await freshDb();
      await db.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      await expect(
         db.transaction(async (tx) => {
            await tx.run("INSERT INTO t VALUES (1)");
            await tx.run("INSERT INTO t VALUES (1)");
         }),
      ).rejects.toThrow(/Duplicate key/i);
      expect(await db.all("SELECT id FROM t")).toHaveLength(0);
      await db.run("INSERT INTO t VALUES (3)");
      expect(await db.all("SELECT id FROM t")).toHaveLength(1);
   });

   it("keeps other statements out until it ends", async () => {
      const db = await freshDb();
      await db.run("CREATE TABLE t (n INTEGER)");
      await db.run("INSERT INTO t VALUES (0)");
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const order: string[] = [];
      const tx = db.transaction(async (q) => {
         const row = await q.get<{ n: number }>("SELECT n FROM t");
         await gate;
         await q.run("UPDATE t SET n = ?", [Number(row!.n) + 1]);
         order.push("tx");
      });
      const outside = db
         .run("UPDATE t SET n = n + 10")
         .then(() => order.push("outside"));
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(order).toEqual([]);
      release();
      await Promise.all([tx, outside]);
      expect(order).toEqual(["tx", "outside"]);
      expect(Number((await db.get<{ n: number }>("SELECT n FROM t"))!.n)).toBe(
         11,
      );
   });
});

describe("what a version is bound to", () => {
   const row = {
      contentHash: "hash-1.0.0",
      manifestPath: null as string | null,
      manifestDigest: null as string | null,
      binding: "first",
   };

   it("is kept for the content its version has, and goes with it", async () => {
      const { repo } = await freshRepo();
      const put = (versionId: string, binding: typeof row) =>
         repo.putVersionBinding!(ENV_ID, PKG, versionId, binding);
      const get = () => repo.getVersionBinding!(ENV_ID, PKG, "1.0.0");
      expect(await put("1.0.0", row)).toBe(false);
      await repo.commitPublish(newVersion("1.0.0"), always);
      expect(await get()).toBeNull();
      expect(await put("1.0.0", row)).toBe(true);
      const second = {
         ...row,
         manifestPath: "s3://m.json",
         manifestDigest: "d1",
         binding: "second",
      };
      expect(await put("1.0.0", second)).toBe(true);
      expect(await get()).toEqual(second);
      // By a copy of other content, published under the same id before.
      expect(await put("1.0.0", { ...row, contentHash: "other" })).toBe(false);
      expect((await get())?.binding).toBe("second");
      expect(await repo.listVersionBindings!()).toEqual([
         { binding: "second" },
      ]);
      await repo.deleteVersion(ENV_ID, PKG, "1.0.0");
      expect(await get()).toBeNull();
      expect(await repo.listVersionBindings!()).toEqual([]);
   });
});

describe("a version's last input check", () => {
   const contractsOf = (repo: ResourceRepository) =>
      repo as unknown as VersionContractStore;

   it("is kept for the content its version holds, the last one standing", async () => {
      const { repo } = await freshRepo();
      const store = contractsOf(repo);
      await repo.commitPublish(newVersion("1.0.0"), always);
      const checks = () => store.getVersionInputChecks(ENV_ID, PKG, "1.0.0");
      expect(await checks()).toBeNull();
      for (const checkState of ["first", "second"]) {
         await store.putVersionInputChecks(ENV_ID, PKG, "1.0.0", {
            contentHash: "hash-1.0.0",
            checkState,
         });
      }
      expect(await checks()).toEqual({
         contentHash: "hash-1.0.0",
         checkState: "second",
      });
      // A check of a copy whose version was published again, or deleted.
      await store.putVersionInputChecks(ENV_ID, PKG, "1.0.0", {
         contentHash: "other",
         checkState: "late",
      });
      await store.putVersionInputChecks(ENV_ID, PKG, "9.0.0", {
         contentHash: "hash-9.0.0",
         checkState: "late",
      });
      expect((await checks())?.checkState).toBe("second");
      expect(
         await store.getVersionInputChecks(ENV_ID, PKG, "9.0.0"),
      ).toBeNull();
   });

   it("goes with its version", async () => {
      const { repo } = await freshRepo();
      const store = contractsOf(repo);
      await repo.commitPublish(newVersion("1.0.0"), always);
      await store.putVersionInputChecks(ENV_ID, PKG, "1.0.0", {
         contentHash: "hash-1.0.0",
         checkState: "s",
      });
      await repo.deleteVersion(ENV_ID, PKG, "1.0.0");
      expect(
         await store.getVersionInputChecks(ENV_ID, PKG, "1.0.0"),
      ).toBeNull();
   });
});

describe("VersionRepository", () => {
   it("records a version, gets it and lists it", async () => {
      const { repo } = await freshRepo();
      const { version, promoted } = await repo.commitPublish(
         newVersion("1.0.0", { manifestPath: "gs://m/1.json" }),
         always,
      );
      expect(promoted).toBe(true);
      expect(version).toMatchObject({
         versionId: "1.0.0",
         packageName: PKG,
         dirName: "1.0.0",
         contentHash: "hash-1.0.0",
         sourceLocation: "/src/1.0.0",
         manifestPath: "gs://m/1.json",
         archived: false,
         archivedAt: null,
         demotedAt: null,
         description: "release 1.0.0",
         gitRef: null,
      });
      expect(version.promotedAt).toBeInstanceOf(Date);
      expect(await repo.getVersion(ENV_ID, PKG, "1.0.0")).toEqual(version);
      expect(await repo.getVersion(ENV_ID, PKG, "9.9.9")).toBeNull();

      await repo.commitPublish(newVersion("1.1.0+build.5"), never);
      expect(
         (await repo.listVersions(ENV_ID, PKG)).map((v) => [
            v.versionId,
            v.dirName,
         ]),
      ).toEqual([
         ["1.0.0", "1.0.0"],
         ["1.1.0+build.5", "1.1.0_build.5"],
      ]);
      expect(await repo.listVersionsByEnvironment(ENV_ID)).toHaveLength(2);
   });

   it("moves latest only when the rule says so, and stamps both sides", async () => {
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), always);
      const second = await repo.commitPublish(newVersion("2.0.0"), never);
      expect(second.promoted).toBe(false);
      expect(second.version.promotedAt).toBeNull();
      expect(await latestOf(repo)).toBe("1.0.0");

      const seen: (string | null)[] = [];
      await repo.commitPublish(newVersion("3.0.0"), (current) => {
         seen.push(current);
         return true;
      });
      expect(seen).toEqual(["1.0.0"]);
      expect(await latestOf(repo)).toBe("3.0.0");
      expect(
         (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!.demotedAt,
      ).toBeInstanceOf(Date);
      expect(
         (await repo.getVersion(ENV_ID, PKG, "3.0.0"))!.promotedAt,
      ).toBeInstanceOf(Date);
   });

   it("refuses a version that already has a row, changing nothing", async () => {
      const { repo } = await freshRepo();
      const first = await repo.commitPublish(newVersion("1.0.0"), always);
      await repo.commitPublish(newVersion("2.0.0"), never);
      await expectReason(
         repo.commitPublish(
            newVersion("2.0.0", { contentHash: "different" }),
            always,
         ),
         "VERSION_CONFLICT",
      );
      expect((await repo.getVersion(ENV_ID, PKG, "2.0.0"))!.contentHash).toBe(
         "hash-2.0.0",
      );
      expect(await latestOf(repo)).toBe("1.0.0");
      expect(await repo.getVersion(ENV_ID, PKG, "1.0.0")).toEqual(
         first.version,
      );
   });

   it("writes nothing when the package has no row", async () => {
      const { repo } = await freshRepo();
      await expect(
         repo.commitPublish(
            { ...newVersion("1.0.0"), packageName: "ghost" },
            always,
         ),
      ).rejects.toBeInstanceOf(PackageNotFoundError);
      expect(await repo.listVersions(ENV_ID, "ghost")).toEqual([]);
   });

   it("writes a package's row with its first version when asked, and neither when the commit fails", async () => {
      const { repo } = await freshRepo();
      const ghost = { ...newVersion("1.0.0"), packageName: "ghost" };
      await expect(
         repo.commitPublish(
            ghost,
            () => {
               throw new Error("rule failed");
            },
            { createPackage: true },
         ),
      ).rejects.toThrow("rule failed");
      expect(await repo.getPackageByName(ENV_ID, "ghost")).toBeNull();

      await repo.commitPublish(ghost, always, { createPackage: true });
      expect(await repo.getPackageByName(ENV_ID, "ghost")).toMatchObject({
         name: "ghost",
         latestVersion: "1.0.0",
      });
      // An existing row is kept as it is.
      const before = await repo.getPackageByName(ENV_ID, PKG);
      await repo.commitPublish(newVersion("1.0.0"), always, {
         createPackage: true,
      });
      expect((await repo.getPackageByName(ENV_ID, PKG))!.id).toBe(before!.id);
   });

   it("writes nothing when the promote rule throws", async () => {
      const { repo } = await freshRepo();
      await expect(
         repo.commitPublish(newVersion("1.0.0"), () => {
            throw new Error("rule failed");
         }),
      ).rejects.toThrow("rule failed");
      expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);
      expect(await latestOf(repo)).toBeNull();
   });

   it("serializes concurrent publishes, so the promote rule sees each one's result", async () => {
      const { repo } = await freshRepo();
      const higher = (candidate: string) => (current: string | null) =>
         current === null || Number(candidate[0]) > Number(current[0]);
      await Promise.all(
         ["3.0.0", "1.0.0", "5.0.0", "2.0.0", "4.0.0"].map((v) =>
            repo.commitPublish(newVersion(v), higher(v)),
         ),
      );
      expect(await latestOf(repo)).toBe("5.0.0");
      expect(await repo.listVersions(ENV_ID, PKG)).toHaveLength(5);
   });

   it("setLatestVersion moves the pointer to an existing, unarchived version", async () => {
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), always);
      await repo.commitPublish(newVersion("2.0.0"), always);

      expect(await repo.setLatestVersion(ENV_ID, PKG, "1.0.0")).toBe(true);
      expect(await latestOf(repo)).toBe("1.0.0");
      expect(
         (await repo.getVersion(ENV_ID, PKG, "2.0.0"))!.demotedAt,
      ).toBeInstanceOf(Date);
      // Already latest: nothing moves.
      expect(await repo.setLatestVersion(ENV_ID, PKG, "1.0.0")).toBe(false);
      // The guard is evaluated against the current latest.
      expect(await repo.setLatestVersion(ENV_ID, PKG, "2.0.0", never)).toBe(
         false,
      );
      expect(await latestOf(repo)).toBe("1.0.0");

      await expectReason(
         repo.setLatestVersion(ENV_ID, PKG, "9.0.0"),
         "VERSION_NOT_FOUND",
      );
      await repo.setVersionArchived(ENV_ID, PKG, "2.0.0", true);
      await expectReason(
         repo.setLatestVersion(ENV_ID, PKG, "2.0.0"),
         "VERSION_ARCHIVED",
      );
      expect(await latestOf(repo)).toBe("1.0.0");
   });

   it("archives and unarchives, and repeating a state changes nothing", async () => {
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), always);
      await repo.commitPublish(newVersion("2.0.0"), always);

      const archived = await repo.setVersionArchived(
         ENV_ID,
         PKG,
         "1.0.0",
         true,
      );
      expect(archived.archived).toBe(true);
      expect(archived.archivedAt).toBeInstanceOf(Date);
      const again = await repo.setVersionArchived(ENV_ID, PKG, "1.0.0", true);
      expect(again).toEqual(archived);

      const restored = await repo.setVersionArchived(
         ENV_ID,
         PKG,
         "1.0.0",
         false,
      );
      expect(restored.archived).toBe(false);
      expect(restored.archivedAt).toBeNull();
   });

   it("never archives latest, or the last version in service", async () => {
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), never);
      // Under explicit promotion there may be no latest at all; the last
      // version in service is still kept.
      await expectReason(
         repo.setVersionArchived(ENV_ID, PKG, "1.0.0", true),
         "VERSION_IS_LAST_ACTIVE",
      );

      await repo.commitPublish(newVersion("2.0.0"), always);
      await expectReason(
         repo.setVersionArchived(ENV_ID, PKG, "2.0.0", true),
         "VERSION_IS_LATEST",
      );
      await repo.setVersionArchived(ENV_ID, PKG, "1.0.0", true);
      expect((await repo.getVersion(ENV_ID, PKG, "2.0.0"))!.archived).toBe(
         false,
      );
      await expectReason(
         repo.setVersionArchived(ENV_ID, PKG, "9.0.0", true),
         "VERSION_NOT_FOUND",
      );
   });

   it("deletes a version's row, leaving the others, and frees its id", async () => {
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), always);
      await repo.commitPublish(newVersion("2.0.0"), always);
      const deleted = await repo.deleteVersion(ENV_ID, PKG, "1.0.0");
      expect(deleted.wasLast).toBe(false);
      expect(deleted.version.versionId).toBe("1.0.0");
      expect(deleted.version.contentHash).toBe("hash-1.0.0");
      expect(await repo.getVersion(ENV_ID, PKG, "1.0.0")).toBeNull();
      expect(
         (await repo.listVersions(ENV_ID, PKG)).map((v) => v.versionId),
      ).toEqual(["2.0.0"]);
      expect(await latestOf(repo)).toBe("2.0.0");
      // The id is free: publishing it again, with other content, is a new row.
      const again = await repo.commitPublish(
         newVersion("1.0.0", { contentHash: "other" }),
         never,
      );
      expect(again.version.contentHash).toBe("other");
      await expectReason(
         repo.deleteVersion(ENV_ID, PKG, "9.0.0"),
         "VERSION_NOT_FOUND",
      );
   });

   it("deletes an archived version, but never latest or the last one in service while others remain", async () => {
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), always);
      await repo.commitPublish(newVersion("2.0.0"), always);
      await expectReason(
         repo.deleteVersion(ENV_ID, PKG, "2.0.0"),
         "VERSION_IS_LATEST",
      );
      await repo.setVersionArchived(ENV_ID, PKG, "1.0.0", true);
      await repo.commitPublish(newVersion("3.0.0"), never);
      // 2.0.0 is latest, 3.0.0 is in service, 1.0.0 is archived.
      const archived = await repo.deleteVersion(ENV_ID, PKG, "1.0.0");
      expect(archived.version.archived).toBe(true);
      expect(archived.wasLast).toBe(false);

      // Explicit promotion: no latest. With an archived version left, the
      // last version in service is kept.
      const other = await freshRepo();
      await other.repo.commitPublish(newVersion("1.0.0"), never);
      await other.repo.commitPublish(newVersion("2.0.0"), never);
      await other.repo.setVersionArchived(ENV_ID, PKG, "1.0.0", true);
      await expectReason(
         other.repo.deleteVersion(ENV_ID, PKG, "2.0.0"),
         "VERSION_IS_LAST_ACTIVE",
      );
      expect(
         (await other.repo.getVersion(ENV_ID, PKG, "2.0.0"))!.archived,
      ).toBe(false);
   });

   it("deletes a package left with no versions: its row and runs, keeping its versions' own auto-runs for their reclaim", async () => {
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), always);
      await repo.createMaterialization(
         ENV_ID,
         PKG,
         "MANIFEST_FILE_READY",
         null,
         {
            version: "1.0.0",
         },
      );
      // 1.0.0's own auto-run: what its reclaim drops, then deletes.
      const owed = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "MANIFEST_FILE_READY",
         { scope: "version", mode: "auto" },
         { version: "1.0.0" },
      );
      // Its own orchestrated run is the caller's: it goes with the package.
      await repo.createMaterialization(
         ENV_ID,
         PKG,
         "MANIFEST_FILE_READY",
         { scope: "version", mode: "orchestrated" },
         { version: "1.0.0" },
      );
      // An unrelated package keeps everything.
      await repo.createPackage({
         environmentId: ENV_ID,
         name: "other",
      });
      await repo.createMaterialization(ENV_ID, "other", "MANIFEST_FILE_READY");

      // The version's delete leaves the package; deleting the package is
      // its own step, refused while it has a version.
      await repo.commitPublish(newVersion("2.0.0"), never);
      expect(await repo.deletePackageIfNoVersions(ENV_ID, PKG)).toBe(false);
      expect((await repo.deleteVersion(ENV_ID, PKG, "2.0.0")).wasLast).toBe(
         false,
      );
      const deleted = await repo.deleteVersion(ENV_ID, PKG, "1.0.0");
      expect(deleted.wasLast).toBe(true);
      expect(await repo.getPackageByName(ENV_ID, PKG)).not.toBeNull();

      expect(await repo.deletePackageIfNoVersions(ENV_ID, PKG)).toBe(true);
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      expect(await repo.hasVersions(ENV_ID, PKG)).toBe(false);
      expect(
         (await repo.listMaterializations(ENV_ID, PKG)).map((m) => m.id),
      ).toEqual([owed.id]);
      expect(await repo.getPackageByName(ENV_ID, "other")).not.toBeNull();
      expect(await repo.listMaterializations(ENV_ID, "other")).toHaveLength(1);
   });

   it("removes the package once two concurrent deletes take both its versions", async () => {
      // Each delete alone leaves a version; the two share the registry's
      // transaction, so the second sees it is deleting the last one.
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), never);
      await repo.commitPublish(newVersion("2.0.0"), never);
      const outcomes = await Promise.all([
         repo.deleteVersion(ENV_ID, PKG, "1.0.0"),
         repo.deleteVersion(ENV_ID, PKG, "2.0.0"),
      ]);
      expect(outcomes.map((o) => o.wasLast).sort()).toEqual([false, true]);
      expect(await repo.deletePackageIfNoVersions(ENV_ID, PKG)).toBe(true);
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
   });

   it("publishing a deleted version's id again clears that id's own runs, and nothing else", async () => {
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), always);
      await repo.commitPublish(newVersion("2.0.0"), always);
      const own = { scope: "version", mode: "auto" };
      // 1.0.0's own run, a run 1.0.0 built under `scope: package` that the
      // other versions share, and 2.0.0's own run.
      await repo.createMaterialization(ENV_ID, PKG, "FAILED", own, {
         version: "1.0.0",
      });
      const shared = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "MANIFEST_FILE_READY",
         { scope: "package", mode: "auto" },
         { version: "1.0.0" },
      );
      const sibling = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "MANIFEST_FILE_READY",
         own,
         { version: "2.0.0" },
      );
      await repo.deleteVersion(ENV_ID, PKG, "1.0.0");
      await repo.commitPublish(
         newVersion("1.0.0", { contentHash: "other" }),
         never,
      );
      expect(
         (await repo.listMaterializations(ENV_ID, PKG)).map((m) => m.id).sort(),
      ).toEqual([shared.id, sibling.id].sort());
   });

   it("binds and clears a version's manifest", async () => {
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), always);
      expect(
         (
            await repo.setVersionManifestPath(
               ENV_ID,
               PKG,
               "1.0.0",
               "s3://m.json",
            )
         ).manifestPath,
      ).toBe("s3://m.json");
      expect(
         (await repo.setVersionManifestPath(ENV_ID, PKG, "1.0.0", null))
            .manifestPath,
      ).toBeNull();
      await expectReason(
         repo.setVersionManifestPath(ENV_ID, PKG, "9.0.0", null),
         "VERSION_NOT_FOUND",
      );
   });

   it("marks a version host-owned only when asked, never on a manifest alone, and keeps the mark through a clear", async () => {
      const { repo } = await freshRepo();
      // A publish records the mark it is given, false when none.
      expect(
         (await repo.commitPublish(newVersion("1.0.0"), always)).version
            .hostOwned,
      ).toBe(false);
      expect(
         (
            await repo.commitPublish(
               newVersion("2.0.0", {
                  manifestPath: "s3://m.json",
                  hostOwned: true,
               }),
               never,
            )
         ).version.hostOwned,
      ).toBe(true);

      // Recording a manifest does not mark it: only a bind that bound does.
      expect(
         (
            await repo.setVersionManifestPath(
               ENV_ID,
               PKG,
               "1.0.0",
               "s3://typo.json",
            )
         ).hostOwned,
      ).toBe(false);
      expect(
         (await repo.setVersionManifestPath(ENV_ID, PKG, "1.0.0", null))
            .hostOwned,
      ).toBe(false);

      // Marked, it keeps the mark through a clear.
      await repo.setVersionManifestPath(ENV_ID, PKG, "1.0.0", "s3://m.json");
      await repo.markVersionHostOwned(ENV_ID, PKG, "1.0.0");
      expect(
         await repo.setVersionManifestPath(ENV_ID, PKG, "1.0.0", null),
      ).toMatchObject({ manifestPath: null, hostOwned: true });
      expect((await repo.getVersion(ENV_ID, PKG, "1.0.0"))!.hostOwned).toBe(
         true,
      );
      // Marking a version with no row does nothing.
      await repo.markVersionHostOwned(ENV_ID, PKG, "9.0.0");

      // A row with no mark and no owner is no longer read from its manifest:
      // migration owner_and_run_columns gave every such row an owner (#2852;
      // owner_and_run_columns.spec.ts).
   });

   it("deletes a package's versions with the package, and an environment's with it", async () => {
      const { repo, packageId } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), always);
      await repo.deletePackage(packageId);
      expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);

      const again = await repo.createPackage({
         environmentId: ENV_ID,
         name: PKG,
      });
      expect(again.latestVersion).toBeNull();
      await repo.commitPublish(newVersion("1.0.0"), always);
      await repo.deleteEnvironment(ENV_ID);
      expect(await repo.listVersionsByEnvironment(ENV_ID)).toEqual([]);
   });

   it("sets a package's description only on a row that exists, never creating one", async () => {
      const { repo, packageId } = await freshRepo();
      expect(await repo.setPackageDescription(ENV_ID, PKG, "Sales")).toBe(true);
      expect((await repo.getPackageByName(ENV_ID, PKG))!.description).toBe(
         "Sales",
      );
      expect(await repo.setPackageDescription(ENV_ID, PKG, null)).toBe(true);
      expect(
         (await repo.getPackageByName(ENV_ID, PKG))!.description ?? null,
      ).toBeNull();
      await repo.deletePackage(packageId);
      expect(await repo.setPackageDescription(ENV_ID, PKG, "Sales")).toBe(
         false,
      );
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
   });

   // The embedded driver's own statement queue, or a DuckDB-only store.
   duckdbOnly(
      "lets no publish commit between a package delete's statements",
      async () => {
         // A further version publishes without the package lock a package
         // delete holds, so only the database keeps its commit out of the
         // middle of the delete. The commit is started the moment the delete
         // has removed the versions: queued behind that statement on the
         // connection, it runs before the delete's next one unless the delete
         // is one transaction.
         const { db, repo, packageId } = await freshRepo();
         await repo.commitPublish(newVersion("1.0.0"), always);
         // Either statement path: the delete reads back what it removed.
         const conn = db as unknown as {
            runUnlocked(c: unknown, q: string, p?: unknown[]): Promise<void>;
            allUnlocked(
               c: unknown,
               q: string,
               p?: unknown[],
            ): Promise<unknown[]>;
         };
         let racing: Promise<unknown> | undefined;
         const raceAfter = (q: string) => {
            if (!racing && /^DELETE FROM versions WHERE/.test(q.trim())) {
               // Its own request: started detached, as a request of its own
               // holds none of the delete's locks.
               racing = new Promise<unknown>((resolve) =>
                  locks.detach(() =>
                     repo
                        .commitPublish(newVersion("2.0.0"), always)
                        .then(resolve, resolve),
                  ),
               );
            }
         };
         const runUnlocked = conn.runUnlocked.bind(db);
         conn.runUnlocked = async (c, q, p) => {
            await runUnlocked(c, q, p);
            raceAfter(q);
         };
         const allUnlocked = conn.allUnlocked.bind(db);
         conn.allUnlocked = async (c, q, p) => {
            const rows = await allUnlocked(c, q, p);
            raceAfter(q);
            return rows;
         };
         await repo.deletePackage(packageId);
         expect(racing).toBeDefined();
         // Refused as not found (a 404, not a 500): its package went, entirely,
         // before it could commit.
         const refused = await racing;
         expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
         expect(refused).toBeInstanceOf(PackageNotFoundError);
      },
   );

   // The embedded driver's own statement queue, or a DuckDB-only store.
   duckdbOnly(
      "lets no publish commit between an environment delete's statements",
      async () => {
         // The control plane unloads a whole environment from a worker while a
         // version of one of its packages may be publishing. The commit is
         // started the moment the delete has removed the environment's versions:
         // queued behind that statement, it runs before the next one unless the
         // delete is one transaction.
         const { db, repo } = await freshRepo();
         await repo.commitPublish(newVersion("1.0.0"), always);
         const conn = db as unknown as {
            runUnlocked(c: unknown, q: string, p?: unknown[]): Promise<void>;
            allUnlocked(
               c: unknown,
               q: string,
               p?: unknown[],
            ): Promise<unknown[]>;
         };
         let racing: Promise<unknown> | undefined;
         const raceAfter = (q: string) => {
            if (
               !racing &&
               /^DELETE FROM versions WHERE environment_id = \?$/.test(q.trim())
            ) {
               // Its own request: started detached, as a request of its own
               // holds none of the delete's locks.
               racing = new Promise<unknown>((resolve) =>
                  locks.detach(() =>
                     repo
                        .commitPublish(newVersion("2.0.0"), always)
                        .then(resolve, resolve),
                  ),
               );
            }
         };
         const runUnlocked = conn.runUnlocked.bind(db);
         conn.runUnlocked = async (c, q, p) => {
            await runUnlocked(c, q, p);
            raceAfter(q);
         };
         const allUnlocked = conn.allUnlocked.bind(db);
         conn.allUnlocked = async (c, q, p) => {
            const rows = await allUnlocked(c, q, p);
            raceAfter(q);
            return rows;
         };
         const deleting = await repo.deleteEnvironment(ENV_ID).then(
            () => undefined,
            (err: unknown) => err,
         );
         expect(racing).toBeDefined();
         const refused = await racing;
         expect(deleting).toBeUndefined();
         // Nothing of the environment is left, and the racing commit wrote
         // nothing: its package went with the environment.
         expect(await repo.listVersionsByEnvironment(ENV_ID)).toEqual([]);
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
         expect(await repo.getEnvironmentById(ENV_ID)).toBeNull();
         expect(refused).toBeInstanceOf(PackageNotFoundError);
      },
   );

   it("says whether a package has any version", async () => {
      const { repo } = await freshRepo();
      expect(await repo.hasVersions(ENV_ID, PKG)).toBe(false);
      await repo.commitPublish(newVersion("1.0.0"), never);
      expect(await repo.hasVersions(ENV_ID, PKG)).toBe(true);
      expect(await repo.hasVersions(ENV_ID, "other")).toBe(false);
   });

   it("lets only one of two concurrent archives take the second-to-last version", async () => {
      // No latest (explicit promotion), two versions in service: each archive
      // alone is allowed, both together would leave none. The guard and the
      // write share one transaction, so exactly one wins.
      const { repo } = await freshRepo();
      await repo.commitPublish(newVersion("1.0.0"), never);
      await repo.commitPublish(newVersion("2.0.0"), never);
      const outcomes = await Promise.allSettled([
         repo.setVersionArchived(ENV_ID, PKG, "1.0.0", true),
         repo.setVersionArchived(ENV_ID, PKG, "2.0.0", true),
      ]);
      expect(outcomes.filter((o) => o.status === "fulfilled")).toHaveLength(1);
      const refused = outcomes.find((o) => o.status === "rejected") as
         | PromiseRejectedResult
         | undefined;
      expect((refused!.reason as PackageVersionError).reason).toBe(
         "VERSION_IS_LAST_ACTIVE",
      );
      const active = (await repo.listVersions(ENV_ID, PKG)).filter(
         (v) => !v.archived,
      );
      expect(active).toHaveLength(1);
   });

   it("tells a duplicate key from a foreign-key failure", async () => {
      // A version insert can only be a VERSION_CONFLICT when the key is taken;
      // a missing environment must not read as one.
      const db = await freshDb();
      await db.run("CREATE TABLE parent (id INTEGER PRIMARY KEY)");
      await db.run(
         "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
      );
      await db.run("INSERT INTO parent VALUES (1)");
      await db.run("INSERT INTO child VALUES (1, 1)");
      const duplicate = await db
         .run("INSERT INTO child VALUES (1, 1)")
         .catch((err: unknown) => err);
      const foreignKey = await db
         .run("INSERT INTO child VALUES (2, 99)")
         .catch((err: unknown) => err);
      expect(isUniqueViolation(duplicate)).toBe(true);
      expect(foreignKey).toBeInstanceOf(Error);
      expect(isUniqueViolation(foreignKey)).toBe(false);
   });
});

describe("versions schema upgrade", () => {
   it("adds the versions table and the two new columns to a store that predates them, keeping its rows", async () => {
      const db = await freshDb();
      // The shapes main shipped before versions, indexes included: ADD COLUMN
      // on an indexed table is the step most likely to fail.
      await db.run(`
         CREATE TABLE environments (
            id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL UNIQUE,
            path VARCHAR NOT NULL, description VARCHAR, metadata JSON,
            created_at TIMESTAMP NOT NULL, updated_at TIMESTAMP NOT NULL)`);
      await db.run(`
         CREATE TABLE packages (
            id VARCHAR PRIMARY KEY, environment_id VARCHAR NOT NULL,
            name VARCHAR NOT NULL, description VARCHAR,
            manifest_path VARCHAR NOT NULL, metadata JSON,
            created_at TIMESTAMP NOT NULL, updated_at TIMESTAMP NOT NULL,
            FOREIGN KEY (environment_id) REFERENCES environments(id),
            UNIQUE (environment_id, name))`);
      await db.run(`
         CREATE TABLE materializations (
            id VARCHAR PRIMARY KEY, environment_id VARCHAR NOT NULL,
            package_name VARCHAR NOT NULL, status VARCHAR NOT NULL,
            active_key VARCHAR, started_at TIMESTAMP, completed_at TIMESTAMP,
            error TEXT, metadata JSON, manifest JSON,
            created_at TIMESTAMP NOT NULL, updated_at TIMESTAMP NOT NULL,
            FOREIGN KEY (environment_id) REFERENCES environments(id))`);
      await db.run(
         "CREATE INDEX idx_packages_environment_id ON packages(environment_id)",
      );
      await db.run(
         "CREATE INDEX idx_materializations_environment_package ON materializations(environment_id, package_name)",
      );
      await db.run(
         "CREATE UNIQUE INDEX idx_materializations_active_key ON materializations(active_key)",
      );
      await db.run(
         "INSERT INTO environments VALUES ('env-1', 'env', '/env', NULL, NULL, now(), now())",
      );
      await db.run(
         "INSERT INTO packages VALUES ('p-1', 'env-1', 'sales', 'kept', '/env/sales', NULL, now(), now())",
      );
      await db.run(
         "INSERT INTO materializations (id, environment_id, package_name, status, created_at, updated_at) VALUES ('m-1', 'env-1', 'sales', 'SUCCESS', now(), now())",
      );

      await initializeSchema(db);

      const columns = async (table: string) =>
         (
            await db.all<{ column_name: string }>(
               "SELECT column_name FROM duckdb_columns() WHERE table_name = ?",
               [table],
            )
         ).map((row) => row.column_name);
      expect(await columns("packages")).toContain("latest_version");
      expect(await columns("materializations")).toContain("version");
      expect(await columns("versions")).toEqual([
         "version_id",
         "environment_id",
         "package_name",
         "dir_name",
         "content_hash",
         "source_location",
         "manifest_path",
         "archive_status",
         "archived_at",
         "promoted_at",
         "demoted_at",
         "description",
         "git_commit_sha",
         "git_ref",
         "created_at",
         "updated_at",
         "host_owned",
         "restore_status",
         "revision",
         "seq",
         "origin",
         "parent_version",
         "pinned",
         "owner",
         "files",
         "last_compile_result",
         "last_compile_at",
         "last_compile_error",
         "last_read_failure_at",
      ]);

      const repo = createDuckDBRepository(db);
      const pkg = await repo.getPackageByName("env-1", "sales");
      expect(pkg).toMatchObject({ id: "p-1", description: "kept" });
      expect(pkg!.latestVersion).toBeNull();
      expect(await repo.getMaterializationById("m-1")).not.toBeNull();

      // And the upgraded store takes versions.
      await repo.commitPublish(
         { ...newVersion("1.0.0"), environmentId: "env-1" },
         always,
      );
      expect(
         (await repo.getPackageByName("env-1", "sales"))!.latestVersion,
      ).toBe("1.0.0");
   });

   it("marks the rows a store held before host_owned by their manifest, or a host's build of them", async () => {
      const { db, repo } = await freshRepo();
      for (const v of ["1.0.0", "2.0.0", "3.0.0", "4.0.0"]) {
         await repo.commitPublish(newVersion(v), never);
      }
      await repo.setVersionManifestPath(ENV_ID, PKG, "2.0.0", "s3://m.json");
      // As a store that predates the column holds it once it is added: NULL,
      // and with no ledger, so the next boot runs migration 0016's backfill
      // (and 0029's after it, a store that predates `host_owned` having no
      // `owner` either).
      await db.run("UPDATE versions SET host_owned = NULL, owner = NULL");
      await forgetMigrationLedger(db);
      // 3.0.0 a host built (and cleared, so it names no manifest); 4.0.0
      // only this server did.
      for (const [id, version, mode] of [
         ["m-3", "3.0.0", "orchestrated"],
         ["m-4", "4.0.0", "auto"],
      ]) {
         await db.run(
            `INSERT INTO materializations (id, environment_id, package_name, status, metadata, created_at, updated_at, version)
             VALUES (?, ?, ?, 'MANIFEST_FILE_READY', ?, now(), now(), ?)`,
            [id, ENV_ID, PKG, JSON.stringify({ mode }), version],
         );
      }

      await initializeSchema(db);

      const owned = Object.fromEntries(
         (await repo.listVersions(ENV_ID, PKG)).map((v) => [
            v.versionId,
            v.hostOwned,
         ]),
      );
      expect(owned).toEqual({
         "1.0.0": false,
         "2.0.0": true,
         "3.0.0": true,
         "4.0.0": false,
      });
      // Filled once: every row has a value, so a later boot changes nothing.
      expect(
         await db.all("SELECT 1 FROM versions WHERE host_owned IS NULL"),
      ).toEqual([]);
   });

   // The embedded driver's own statement queue, or a DuckDB-only store.
   duckdbOnly(
      "lets a release that predates versions reset the store with --init",
      async () => {
         // A downgraded server's --init drops only the tables it knows, in its
         // own order, and leaves `versions` behind. Nothing may stop it dropping
         // `environments`: DuckDB refuses to drop a table another references.
         const { db, repo } = await freshRepo();
         await repo.commitPublish(newVersion("1.0.0"), always);
         const knownBeforeVersions = [
            "build_manifests",
            "incremental_ledger",
            "materializations",
            "packages",
            "connections",
            "storage_destinations",
            "environments",
            "themes",
            "entity_embeddings",
            "entity_keyphrases",
            "source_summaries",
         ];
         for (const table of knownBeforeVersions) {
            await db.run(`DROP TABLE IF EXISTS ${table}`);
         }

         const left = (
            await db.all<{ table_name: string }>(
               "SELECT table_name FROM duckdb_tables() WHERE table_name IN ('environments', 'versions')",
            )
         ).map((row) => row.table_name);
         expect(left).toEqual(["versions"]);
      },
   );
});
