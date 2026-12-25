// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What the package lists read (migration package_list_columns), and the
// writes behind it.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import type { LastCompile, ResourceRepository } from "../DatabaseInterface";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { createDuckDBRepository } from "./DuckDBRepository";
import { MAX_FAILED_FIRST_PUBLISHES } from "./PackageListRepository";

const at = (second: number) => new Date(Date.UTC(2026, 11, 22, 0, 0, second));
const ok = (second: number): LastCompile => ({
   result: "succeeded",
   finishedAt: at(second),
});
const failed = (
   second: number,
   error = "boom",
): LastCompile & { result: "failed" } => ({
   result: "failed",
   finishedAt: at(second),
   error,
});
const unread = (second: number) => ({
   result: "unread" as const,
   finishedAt: at(second),
});

describe("the package lists' rows", () => {
   let close: () => Promise<void>;
   let db: CatalogDriver;
   let repo: ResourceRepository;
   let envId: string;

   beforeEach(async () => {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      const catalog = await openSpecCatalog();
      close = catalog.close;
      db = catalog.db;
      repo = createDuckDBRepository(db);
      envId = (await repo.createEnvironment({ name: "env", path: "/tmp/env" }))
         .id;
   });

   afterEach(async () => {
      await close().catch(() => undefined);
   });

   const publish = (
      packageName: string,
      versionId: string,
      {
         promote = true,
         lastCompile = undefined as LastCompile | undefined,
      } = {},
   ) =>
      repo.commitPublish(
         {
            versionId,
            environmentId: envId,
            packageName,
            dirName: versionId,
            contentHash: `h-${versionId}`,
            sourceLocation: `/src/${versionId}`,
            manifestPath: null,
            description: `release ${versionId}`,
            ...(lastCompile ? { lastCompile } : {}),
         },
         () => promote,
         { createPackage: true },
      );
   const list = () => repo.listPackageEntries(envId);
   const only = async () => {
      const rows = await list();
      expect(rows).toHaveLength(1);
      return rows[0]!;
   };

   it("lists a versioned package from its latest version's row", async () => {
      await publish("p", "1.0.0", { lastCompile: ok(1) });
      await publish("p", "2.0.0", { lastCompile: failed(2) });
      expect(await only()).toEqual({
         name: "p",
         versioned: true,
         latestVersion: "2.0.0",
         package: {
            description: null,
            location: null,
            lastCompile: null,
            lastReadFailureAt: null,
         },
         latest: {
            description: "release 2.0.0",
            location: "/src/2.0.0",
            lastCompile: failed(2),
            lastReadFailureAt: null,
         },
         neverPublished: false,
      });
   });

   it("lists a package with versions and no latest, and one with no version, by name", async () => {
      await publish("b", "1.0.0", { promote: false, lastCompile: ok(1) });
      await repo.ensurePackage(envId, "a");
      await repo.ensurePackage(envId, "C");
      expect(
         (await list()).map((r) => [r.name, r.versioned, r.latestVersion]),
      ).toEqual([
         ["C", false, null],
         ["a", false, null],
         ["b", true, null],
      ]);
   });

   it("records a version's compile for its content only, never an older one over a newer, and moves no revision", async () => {
      await publish("p", "1.0.0", { lastCompile: ok(5) });
      const before = await repo.getVersion(envId, "p", "1.0.0");
      const record = (contentHash: string, compile: LastCompile) =>
         repo.recordVersionCompile(
            envId,
            "p",
            { versionId: "1.0.0", contentHash },
            compile,
         );
      await record("other", failed(9));
      await record("h-1.0.0", failed(4));
      expect((await only()).latest.lastCompile).toEqual(ok(5));
      await record("h-1.0.0", failed(6));
      expect((await only()).latest.lastCompile).toEqual(failed(6));
      expect(await repo.getVersion(envId, "p", "1.0.0")).toEqual(before);
   });

   it("creates an unversioned package's row on its first success, and keeps what a failure does not know", async () => {
      await repo.recordPackageCompile(envId, "p", ok(1), {
         location: "/src/p",
         description: "about p",
      });
      const row = (await repo.getPackageByName(envId, "p"))!;
      await repo.recordPackageCompile(envId, "p", failed(2));
      expect(await only()).toMatchObject({
         neverPublished: false,
         package: {
            description: "about p",
            location: "/src/p",
            lastCompile: failed(2),
         },
      });
      await repo.recordPackageCompile(envId, "p", ok(3), {
         description: "about p",
      });
      expect((await only()).package).toEqual({
         description: "about p",
         location: "/src/p",
         lastCompile: ok(3),
         lastReadFailureAt: null,
      });
      // A result is no change of the package; its facts changing is one.
      expect((await repo.getPackageByName(envId, "p"))!.revision).toBe(
         row.revision,
      );
      await repo.recordPackageCompile(envId, "p", ok(3), {
         location: "/src/moved",
      });
      expect((await only()).package).toMatchObject({
         description: null,
         location: "/src/moved",
      });
      expect((await repo.getPackageByName(envId, "p"))!.revision).toBe(
         row.revision + 1,
      );
   });

   it("writes changed facts beside an older compile without replacing the newer result", async () => {
      await repo.recordPackageCompile(envId, "p", ok(1), { description: "a" });
      await repo.recordPackageCompile(envId, "p", failed(2));
      await repo.recordPackageCompile(envId, "p", ok(1), { description: "b" });
      expect((await only()).package).toMatchObject({
         description: "b",
         lastCompile: failed(2),
      });
   });

   it("never writes the description of a package that has versions", async () => {
      await publish("p", "1.0.0");
      await repo.recordPackageCompile(envId, "p", ok(1), {
         location: "/watched/p",
         description: "the watched copy's",
      });
      expect((await only()).package).toEqual({
         description: null,
         location: "/watched/p",
         lastCompile: ok(1),
         lastReadFailureAt: null,
      });
   });

   it("lists a failed first publish until the package publishes, loads or is deleted, in any case of its name", async () => {
      const fail = (name = "Sales") =>
         repo.recordFailedFirstPublish(envId, name, failed(1), "/src/sales");
      await fail();
      expect(await only()).toMatchObject({
         name: "Sales",
         versioned: false,
         neverPublished: true,
         package: { location: "/src/sales", lastCompile: failed(1) },
      });
      // No package row: the release before loads every one at boot.
      expect(await repo.listPackages(envId)).toEqual([]);

      await publish("sales", "1.0.0", { lastCompile: ok(2) });
      expect(await only()).toMatchObject({
         name: "sales",
         neverPublished: false,
      });
      await fail();
      expect(await db.all("SELECT * FROM failed_first_publishes")).toEqual([]);

      await repo.deletePackage(
         (await repo.getPackageByName(envId, "sales"))!.id,
      );
      await fail();
      await repo.recordPackageCompile(envId, "Sales", ok(3));
      expect((await only()).neverPublished).toBe(false);
      await repo.deletePackage(
         (await repo.getPackageByName(envId, "Sales"))!.id,
      );

      await repo.recordPackageCompile(envId, "Sales", failed(4), {
         location: "/src/again",
      });
      expect(await only()).toMatchObject({
         neverPublished: true,
         package: { location: "/src/again", lastCompile: failed(4) },
      });
      // What goes with it is on its transaction: both, or neither.
      await expect(
         repo.deleteFailedFirstPublish(envId, "sales", async () => {
            throw new Error("no purge");
         }),
      ).rejects.toThrow("no purge");
      expect(await list()).toHaveLength(1);
      await repo.deleteFailedFirstPublish(envId, "sales");
      expect(await list()).toEqual([]);
   });

   it("keeps a version's failed read beside its result until a later compile reads everything", async () => {
      await publish("p", "1.0.0", { lastCompile: ok(1) });
      const before = await repo.getVersion(envId, "p", "1.0.0");
      type Compile = Parameters<typeof repo.recordVersionCompile>[3];
      const record = async (compile: Compile) => {
         await repo.recordVersionCompile(
            envId,
            "p",
            { versionId: "1.0.0", contentHash: "h-1.0.0" },
            compile,
         );
         const { lastCompile, lastReadFailureAt } = (await only()).latest;
         return [lastCompile, lastReadFailureAt];
      };
      const read = (second: number, compiled = true): Compile => ({
         result: "read",
         finishedAt: at(second),
         compiled,
      });
      // One older than the result says nothing of now.
      expect(await record(unread(0))).toEqual([ok(1), null]);
      expect(await record(unread(4))).toEqual([ok(1), at(4)]);
      expect(await record(unread(2))).toEqual([ok(1), at(4)]);
      expect(await record(read(3))).toEqual([ok(1), at(4)]);
      expect(await record(read(5))).toEqual([ok(1), null]);
      expect(await record(unread(6))).toEqual([ok(1), at(6)]);
      expect(await record(failed(7))).toEqual([failed(7), null]);
      // Not from the contract: it is no result, and only drops a failure when
      // every file compiled, and only one recorded before it.
      expect(await record(read(6))).toEqual([failed(7), null]);
      expect(await record(read(8, false))).toEqual([failed(7), null]);
      expect(await record(read(9))).toEqual([null, null]);
      // Nothing that ended before the compile that dropped it comes back.
      expect(await record(failed(8))).toEqual([null, null]);
      expect(await record(unread(8))).toEqual([null, null]);
      expect(await record(ok(10))).toEqual([ok(10), null]);
      expect(await repo.getVersion(envId, "p", "1.0.0")).toEqual(before);
   });

   it("keeps an unversioned package's failed read beside its result until the next one", async () => {
      const record = async (
         compile: Parameters<typeof repo.recordPackageCompile>[2],
      ) => {
         await repo.recordPackageCompile(envId, "p", compile);
         const row = await only();
         return [
            row.neverPublished,
            row.package.lastCompile,
            row.package.lastReadFailureAt,
         ];
      };
      // Never read: listed with no result, then beside its first one.
      expect(await record(unread(1))).toEqual([true, null, at(1)]);
      expect(await record(unread(0))).toEqual([true, null, at(1)]);
      expect(await record(failed(2))).toEqual([true, failed(2), null]);
      expect(await record(unread(3))).toEqual([true, failed(2), at(3)]);
      expect(await record(ok(4))).toEqual([false, ok(4), null]);
      expect(await record(unread(5))).toEqual([false, ok(4), at(5)]);
      // The loaded copy's own result, or failed read, written again.
      expect(await record(ok(4))).toEqual([false, ok(4), at(5)]);
      expect(await record(unread(4))).toEqual([false, ok(4), at(5)]);
      expect(await record(failed(6))).toEqual([false, failed(6), null]);
   });

   it("writes a failed first publish to the row of a package with no version, and never to one with versions", async () => {
      await repo.recordPackageCompile(envId, "p", ok(1));
      const first = async (
         compile: Parameters<typeof repo.recordFailedFirstPublish>[2],
      ) => {
         await repo.recordFailedFirstPublish(envId, "p", compile, "/src/p");
         const { package: row, neverPublished } = await only();
         expect(neverPublished).toBe(false);
         return [row.lastCompile, row.lastReadFailureAt];
      };
      expect(await first(unread(2))).toEqual([ok(1), at(2)]);
      expect(await first(failed(3))).toEqual([failed(3), null]);
      // One older than what is recorded changes nothing.
      expect(await first(unread(2))).toEqual([failed(3), null]);
      expect(await db.all("SELECT * FROM failed_first_publishes")).toEqual([]);
      await publish("p", "1.0.0", { lastCompile: ok(4) });
      expect(await first(failed(5))).toEqual([failed(3), null]);
   });

   it("lists the package's row over a failure an older release left beside it", async () => {
      await repo.recordFailedFirstPublish(envId, "p", failed(1), null);
      // What 0.29 writes: it does not know the failure table.
      await db.run(
         "INSERT INTO packages (id, environment_id, name, manifest_path, created_at, updated_at) VALUES ('x', ?, 'P', '', now(), now())",
         [envId],
      );
      expect(await only()).toMatchObject({ name: "P", neverPublished: false });
   });

   it("keeps the newest failures only, and none for an environment that is gone", async () => {
      for (let i = 0; i <= MAX_FAILED_FIRST_PUBLISHES; i++) {
         await repo.recordFailedFirstPublish(envId, `p${i}`, failed(i), null);
      }
      const names = (await list()).map((r) => r.name);
      expect(names).toHaveLength(MAX_FAILED_FIRST_PUBLISHES);
      expect(names).not.toContain("p0");
      await repo.recordFailedFirstPublish("gone", "p", failed(1), null);
      await repo.deleteEnvironment(envId);
      expect(await db.all("SELECT * FROM failed_first_publishes")).toEqual([]);
   });
});
