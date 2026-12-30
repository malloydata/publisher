// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import type { Materialization, ResourceRepository } from "../DatabaseInterface";
import { DuckDBConnection } from "./DuckDBConnection";
import { createDuckDBRepository } from "./DuckDBRepository";
import { RunHistoryCache } from "./RunHistoryCache";
import { initializeSchema } from "./schema";

const ENV = "env-1";
const dbs: DuckDBConnection[] = [];

afterEach(async () => {
   while (dbs.length) await dbs.pop()!.close();
});

async function freshRepo() {
   const db = new DuckDBConnection(":memory:");
   dbs.push(db);
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      `INSERT INTO environments (id, name, path, created_at, updated_at)
       VALUES (?, 'env', '/env', now(), now())`,
      [ENV],
   );
   const repo: ResourceRepository = createDuckDBRepository(db);
   // Reads of a slot's runs: the statement the unbounded list issues.
   const all = spyOn(db, "all");
   const historyReads = () =>
      all.mock.calls.filter(
         ([sql]) =>
            typeof sql === "string" &&
            sql.startsWith(
               "SELECT * FROM materializations WHERE environment_id",
            ) &&
            !sql.includes("LIMIT"),
      ).length;
   return { db, repo, historyReads };
}

const ids = (runs: Materialization[]) => runs.map((m) => m.id).sort();

describe("the run history of a slot", () => {
   it("is read from the store once while nothing writes, however many loads and rebinds ask", async () => {
      const { repo, historyReads } = await freshRepo();
      await repo.createMaterialization(ENV, "pkg", "MANIFEST_FILE_READY");
      const before = historyReads();
      for (let i = 0; i < 25; i++) {
         await repo.listRunHistory!(ENV, "pkg");
         await repo.listRunHistory!(ENV, "pkg", { version: "1.0.0" });
      }
      expect(historyReads() - before).toBe(1);
   });

   it("keeps one history per slot, so a write to one package leaves another's alone", async () => {
      const { repo, historyReads } = await freshRepo();
      await repo.listRunHistory!(ENV, "a");
      await repo.listRunHistory!(ENV, "b");
      const before = historyReads();
      await repo.createMaterialization(ENV, "a", "PENDING");
      await repo.listRunHistory!(ENV, "b");
      expect(historyReads() - before).toBe(0);
      await repo.listRunHistory!(ENV, "a");
      expect(historyReads() - before).toBe(1);
   });

   const writes: Record<
      string,
      (repo: ResourceRepository, run: Materialization) => Promise<unknown>
   > = {
      "a new run": (repo) =>
         repo.createMaterialization(ENV, "pkg", "PENDING", null, {
            version: "2.0.0",
            lockVersion: "2.0.0",
         }),
      "a commit (status and manifest)": (repo, run) =>
         repo.updateMaterialization(run.id, {
            status: "MANIFEST_FILE_READY",
            manifest: { strict: false, entries: {} } as never,
            completedAt: new Date(),
         }),
      "a metadata mark (a reclaim or archive mark)": (repo, run) =>
         repo.updateMaterialization(run.id, {
            metadata: { supersededTables: ["t"] },
         }),
      "a status transition that applies": (repo, run) =>
         repo.updateMaterializationFrom(run.id, { status: "FAILED" }, [
            "PENDING",
         ]),
      "a delete by id": (repo, run) => repo.deleteMaterialization(run.id),
      "a package delete": async (repo) => {
         const pkg = await repo.createPackage({
            environmentId: ENV,
            name: "pkg",
         });
         // The history above was read before this package existed; the delete
         // clears its runs.
         return repo.deletePackage(pkg.id);
      },
   };

   for (const [name, write] of Object.entries(writes)) {
      it(`is read again after ${name}`, async () => {
         const { repo } = await freshRepo();
         const run = await repo.createMaterialization(ENV, "pkg", "PENDING");
         const seen = await repo.listRunHistory!(ENV, "pkg");
         expect(ids(seen)).toEqual([run.id]);
         await write(repo, run);
         const after = await repo.listRunHistory!(ENV, "pkg");
         expect(ids(after)).toEqual(
            ids(await repo.listMaterializations(ENV, "pkg")),
         );
         expect(JSON.stringify(after)).not.toBe(JSON.stringify(seen));
      });
   }

   describe("an environment change", () => {
      const changes: Record<
         string,
         [Parameters<ResourceRepository["applyEnvironmentChange"]>[1], boolean]
      > = {
         "that carries nothing": [{}, false],
         "of syncs only": [{ syncs: () => [] }, false],
         "of credentials only": [{ credentials: () => [] }, false],
         "of a description": [{ description: "readme" }, true],
         "of connections": [{ connections: [] }, true],
         "of storage destinations": [{ storageDestinations: [] }, true],
      };
      for (const [name, [change, drops]] of Object.entries(changes)) {
         it(`${drops ? "drops" : "keeps"} the history cached, ${name}`, async () => {
            const { repo, historyReads } = await freshRepo();
            await repo.createMaterialization(ENV, "pkg", "PENDING");
            await repo.listRunHistory!(ENV, "pkg");
            const before = historyReads();
            await repo.applyEnvironmentChange(ENV, change);
            await repo.listRunHistory!(ENV, "pkg");
            expect(historyReads() - before).toBe(drops ? 1 : 0);
         });
      }
   });

   it("is not read again after a status transition that did not apply", async () => {
      const { repo, historyReads } = await freshRepo();
      const run = await repo.createMaterialization(ENV, "pkg", "PENDING");
      await repo.listRunHistory!(ENV, "pkg");
      const before = historyReads();
      expect(
         await repo.updateMaterializationFrom(run.id, { status: "FAILED" }, [
            "MANIFEST_FILE_READY",
         ]),
      ).toBeNull();
      await repo.listRunHistory!(ENV, "pkg");
      expect(historyReads() - before).toBe(0);
   });

   it("answers a version's runs as the store lists them, newest first, with the runs from before any version when asked", async () => {
      const { repo } = await freshRepo();
      await repo.createMaterialization(ENV, "pkg", "MANIFEST_FILE_READY");
      await repo.createMaterialization(
         ENV,
         "pkg",
         "MANIFEST_FILE_READY",
         null,
         { version: "1.0.0" },
      );
      await repo.createMaterialization(ENV, "pkg", "FAILED", null, {
         version: "2.0.0",
      });
      for (const options of [
         undefined,
         { version: "1.0.0" },
         { version: "1.0.0", includeUnversioned: true },
         { version: "3.0.0", includeUnversioned: true },
      ]) {
         expect(await repo.listRunHistory!(ENV, "pkg", options)).toEqual(
            await repo.listMaterializations(ENV, "pkg", options),
         );
      }
   });

   it("hands each caller its own list, so one that sorts it does not reorder another's", async () => {
      const { repo } = await freshRepo();
      await repo.createMaterialization(ENV, "pkg", "PENDING");
      const first = await repo.listRunHistory!(ENV, "pkg");
      first.length = 0;
      expect(await repo.listRunHistory!(ENV, "pkg")).toHaveLength(1);
   });
});

describe("RunHistoryCache", () => {
   const runs = (tag: string) =>
      [{ id: tag, version: null }] as unknown as Materialization[];

   it("does not keep a read that began before a write landed", async () => {
      const cache = new RunHistoryCache();
      let release!: (r: Materialization[]) => void;
      const slow = cache.read(
         "e",
         "p",
         () => new Promise((resolve) => (release = resolve)),
      );
      cache.invalidate("e", "p");
      release(runs("stale"));
      await slow;
      const fresh = await cache.read("e", "p", async () => runs("fresh"));
      expect(fresh.map((m) => m.id)).toEqual(["fresh"]);
   });

   it("lets concurrent readers of one generation share one load", async () => {
      const cache = new RunHistoryCache();
      let loads = 0;
      const load = async () => {
         loads++;
         return runs("a");
      };
      await Promise.all([
         cache.read("e", "p", load),
         cache.read("e", "p", load),
         cache.read("e", "p", load),
      ]);
      expect(loads).toBe(1);
   });

   it("drops every slot on invalidateAll", async () => {
      const cache = new RunHistoryCache();
      await cache.read("e", "p", async () => runs("old"));
      await cache.read("e", "q", async () => runs("old"));
      cache.invalidateAll();
      expect((await cache.read("e", "p", async () => runs("new")))[0]!.id).toBe(
         "new",
      );
      expect((await cache.read("e", "q", async () => runs("new")))[0]!.id).toBe(
         "new",
      );
   });

   it("never keeps a history longer than its run bound, reading it from the store each time", async () => {
      const cache = new RunHistoryCache({ maxRuns: 3 });
      const long = () =>
         Promise.resolve([
            ...runs("a"),
            ...runs("b"),
            ...runs("c"),
            ...runs("d"),
         ]);
      await cache.read("e", "p", long);
      await cache.read("e", "p", long);
      expect(cache.storeReads).toBe(2);
   });

   it("drops the least recently used histories when the runs kept pass the bound", async () => {
      const cache = new RunHistoryCache({ maxRuns: 3 });
      const two = () => Promise.resolve([...runs("a"), ...runs("b")]);
      await cache.read("e", "first", two);
      // Keeping both would hold four runs: the first, least recently used, goes.
      await cache.read("e", "second", two);
      await cache.read("e", "second", two);
      expect(cache.storeReads).toBe(2);
      await cache.read("e", "first", two);
      expect(cache.storeReads).toBe(3);
   });

   it("keeps a bounded number of slots", async () => {
      const cache = new RunHistoryCache();
      let loads = 0;
      const load = async () => (loads++, runs("a"));
      for (let i = 0; i < 200; i++) await cache.read("e", `p${i}`, load);
      await cache.read("e", "p0", load);
      expect(loads).toBe(201);
   });
});
