// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setSystemTime,
} from "bun:test";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { ResourceRepository, SyncInput } from "../DatabaseInterface";
import { sweepOrphanSecrets } from "../secrets";
import { STORE_MARK_ENVIRONMENT } from "../store_mark";
import { createDuckDBRepository } from "./DuckDBRepository";
import { SyncRepository } from "./SyncRepository";

let close: () => Promise<void>;
let db: CatalogDriver;
let repository: ResourceRepository;
let syncRepository: SyncRepository;
let environmentId: string;

beforeEach(async () => {
   // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
   const catalog = await openSpecCatalog();
   close = catalog.close;
   db = catalog.db;
   repository = createDuckDBRepository(db);
   syncRepository = new SyncRepository(db);
   environmentId = (
      await repository.createEnvironment({ name: "env", path: "/tmp/env" })
   ).id;
});
afterEach(async () => {
   await close().catch(() => undefined);
});

const sync = (name: string, secret = "s1"): SyncInput => ({
   name,
   source: "builtin:twilio",
   package: "shop",
   settings: { start_date: "2024-01-01" },
   secrets: { account_sid: secret },
});

/** Makes the environment's syncs exactly this list, as a push does. */
function seed(list: SyncInput[], environment = "env") {
   return syncRepository.update(environment, () => list);
}

async function syncRows(): Promise<number> {
   const [row] = await db.all<{ n: number }>(
      "SELECT count(*) AS n FROM syncs WHERE environment_id <> ?",
      [STORE_MARK_ENVIRONMENT],
   );
   return Number(row.n);
}

async function secretRows(): Promise<
   { ref: string; ciphertext: string; updated_at: unknown }[]
> {
   return db.all(
      "SELECT ref, ciphertext, updated_at FROM secrets ORDER BY ref",
   );
}

describe("a sync's secrets", () => {
   it("land in the secrets table as one row, and nowhere in the sync's own", async () => {
      await seed([sync("a", "hunter2-secret")]);
      const rows = await secretRows();
      expect(rows).toHaveLength(1);
      expect(rows[0].ref).toBe(`syncs/${environmentId}/a`);
      expect(JSON.parse(rows[0].ciphertext)).toEqual({
         account_sid: "hunter2-secret",
      });
      const [row] = await db.all<Record<string, unknown>>(
         "SELECT * FROM syncs WHERE name = 'a'",
      );
      expect(
         JSON.stringify(row, (_k, v) =>
            typeof v === "bigint" ? String(v) : v,
         ),
      ).not.toContain("hunter2-secret");
      expect(row.secret_ref).toBe(rows[0].ref);
      expect(Object.keys(row)).not.toContain("secrets");
   });

   it("are deleted with the sync, with every sync the environment holds, and when cleared", async () => {
      await seed([sync("a"), sync("b"), sync("c")]);
      expect(await secretRows()).toHaveLength(3);
      await seed([sync("a"), { ...sync("b"), secrets: {} }, sync("c")]);
      expect((await secretRows()).map((r) => r.ref)).toEqual([
         `syncs/${environmentId}/a`,
         `syncs/${environmentId}/c`,
      ]);
      expect(
         (await db.all("SELECT secret_ref FROM syncs WHERE name = 'b'"))[0],
      ).toEqual({
         secret_ref: null,
      });
      await seed([sync("a")]);
      expect(await secretRows()).toHaveLength(1);
      await repository.deleteEnvironment(environmentId);
      expect(await secretRows()).toHaveLength(0);
   });

   it("are read only through the sync's own ref, never one pointed at another row's", async () => {
      await seed([sync("a", "made-up-a"), sync("b", "made-up-b")]);
      await db.run("UPDATE syncs SET secret_ref = ? WHERE name = 'b'", [
         `syncs/${environmentId}/a`,
      ]);
      const [a, b] = await syncRepository.list(environmentId);
      expect(a.secrets).toEqual({ account_sid: "made-up-a" });
      expect(a.secretsUnreadable).toBeUndefined();
      expect(b.secrets).toEqual({});
      expect(b.secretsUnreadable).toBe(true);
   });

   it("are kept by the orphan sweep for a live sync, and removed for one whose row is gone", async () => {
      await seed([sync("live")]);
      await db.run(
         "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, '{}', NULL, now(), now())",
         [`syncs/${environmentId}/gone`],
      );
      await sweepOrphanSecrets(db);
      expect((await secretRows()).map((r) => r.ref)).toEqual([
         `syncs/${environmentId}/live`,
      ]);
      expect(
         (await repository.getSync(environmentId, "live"))?.secrets,
      ).toEqual({ account_sid: "s1" });
   });

   it("go, with the sync, when the release before deleted its environment alone: the next open sweeps both", async () => {
      await seed([sync("a"), sync("b")]);
      // As that release deletes: the environment row, and no sync it does not know of.
      await db.run("DELETE FROM environments WHERE id = ?", [environmentId]);
      expect(await syncRows()).toBe(2);
      expect(await secretRows()).toHaveLength(2);
      await sweepOrphanSecrets(db);
      expect(await syncRows()).toBe(0);
      expect(await secretRows()).toHaveLength(0);
   });

   it("are not rewritten by a push that echoes them, and are by one that changes them", async () => {
      // Each write stamps its own moment, so a rewrite shows however fast the writes run.
      setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
      try {
         await seed([sync("a")]);
         const [first] = await secretRows();
         setSystemTime(new Date("2026-01-01T00:00:01.000Z"));
         await seed([sync("a")]);
         expect((await secretRows())[0].updated_at).toEqual(first.updated_at);
         setSystemTime(new Date("2026-01-01T00:00:02.000Z"));
         await seed([sync("a", "rotated-secret")]);
         const [rotated] = await secretRows();
         expect(JSON.parse(rotated.ciphertext)).toEqual({
            account_sid: "rotated-secret",
         });
         expect(rotated.updated_at).not.toEqual(first.updated_at);
      } finally {
         setSystemTime();
      }
   });

   it("are read as plaintext when a release before encryption wrote plaintext over a sealed row, which keeps its key_id", async () => {
      await seed([sync("a")]);
      await db.run("UPDATE secrets SET key_id = 'k1'");
      expect((await repository.getSync(environmentId, "a"))?.secrets).toEqual(
         sync("a").secrets,
      );
   });

   it("are not read when a sync has none", async () => {
      await seed([{ ...sync("a"), secrets: {} }]);
      expect(await secretRows()).toHaveLength(0);
      expect((await repository.getSync(environmentId, "a"))?.secrets).toEqual(
         {},
      );
   });
});

describe("syncs storage", () => {
   it("stores an environment's syncs, read back by name and listed", async () => {
      await seed([sync("b"), sync("a")]);
      expect(
         (await repository.listSyncs(environmentId)).map((s) => s.name),
      ).toEqual(["a", "b"]);
      expect(await repository.getSync(environmentId, "a")).toMatchObject({
         environmentId,
         name: "a",
         source: "builtin:twilio",
         package: "shop",
         settings: { start_date: "2024-01-01" },
         secrets: { account_sid: "s1" },
      });
      expect(await repository.getSync(environmentId, "nope")).toBeNull();
   });

   it("replaces the list: updates a kept sync in place, adds new ones, drops the rest", async () => {
      await seed([sync("a"), sync("b")]);
      const first = await repository.getSync(environmentId, "a");
      await seed([sync("a", "s2"), sync("c")]);
      expect(
         (await repository.listSyncs(environmentId)).map((s) => s.name),
      ).toEqual(["a", "c"]);
      const kept = await repository.getSync(environmentId, "a");
      expect(kept?.secrets).toEqual({ account_sid: "s2" });
      expect(kept?.createdAt).toEqual(first?.createdAt);
      await seed([]);
      expect(await repository.listSyncs(environmentId)).toEqual([]);
      // The row, and so its secrets, is gone.
      expect(await syncRows()).toBe(0);
   });

   it("keeps one environment's syncs apart from another's, under one name", async () => {
      const other = await repository.createEnvironment({
         name: "other",
         path: "/tmp/other",
      });
      await seed([sync("shared", "for-env")]);
      await seed([sync("shared", "for-other")], "other");
      expect(
         (await repository.getSync(environmentId, "shared"))?.secrets,
      ).toEqual({ account_sid: "for-env" });
      expect((await repository.getSync(other.id, "shared"))?.secrets).toEqual({
         account_sid: "for-other",
      });
   });

   it("is removed with its environment", async () => {
      await seed([sync("a")]);
      await repository.deleteEnvironment(environmentId);
      expect(await syncRows()).toBe(0);
   });

   it("a recreated environment does not inherit the old one's syncs", async () => {
      await seed([sync("a")]);
      await repository.deleteEnvironment(environmentId);
      const again = await repository.createEnvironment({
         name: "env",
         path: "/tmp/env",
      });
      expect(await repository.listSyncs(again.id)).toEqual([]);
   });

   it("leaves the row alone for a write that changes nothing, and moves it for a changed field", async () => {
      await seed([sync("a")]);
      const read = async () => (await repository.getSync(environmentId, "a"))!;
      const before = await read();
      // Key order in the settings is not a change.
      await seed([
         {
            ...sync("a"),
            settings: { start_date: "2024-01-01" },
         },
      ]);
      expect((await read()).updatedAt).toEqual(before.updatedAt);
      expect((await read()).revision).toBe(1);

      await seed([{ ...sync("a"), source: "builtin:stripe", package: "shop" }]);
      const moved = await read();
      expect(moved.source).toBe("builtin:stripe");
      expect(moved.createdAt).toEqual(before.createdAt);
      expect(moved.revision).toBe(2);
   });

   it("reads a sync's row and its secrets as one, whatever write lands between the two reads", async () => {
      await seed([sync("a", "old-secret")]);
      const reached = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      let paused = false;
      // Holds the first read of a sync's row until the test lets it go, as a slow catalog would.
      const holding = (q: CatalogQueries): CatalogQueries => ({
         run: (sql, params) => q.run(sql, params),
         get: (sql, params) => q.get(sql, params),
         all: async <T>(sql: string, params?: unknown[]) => {
            const rows = await q.all<T>(sql, params);
            if (!paused && /FROM syncs/.test(sql)) {
               paused = true;
               reached.resolve();
               await release.promise;
            }
            return rows;
         },
      });
      const slow = Object.assign(Object.create(db) as CatalogDriver, {
         ...holding(db),
         transaction: <T>(fn: (tx: CatalogQueries) => Promise<T>) =>
            db.transaction((tx) => fn(holding(tx))),
      });
      const reading = new SyncRepository(slow).list(environmentId);
      await reached.promise;
      // Started while the read is held, so it lands between the read's two statements, or after the read.
      const writing = seed([
         {
            ...sync("a", "new-secret"),
            source: "builtin:stripe",
         },
      ]);
      release.resolve();
      const [listed] = await Promise.all([reading, writing]);
      expect([listed[0].source, listed[0].secrets]).toEqual([
         "builtin:twilio",
         { account_sid: "old-secret" },
      ]);
   });

   describe("update", () => {
      it("hands decide the stored syncs, and writes what it returns", async () => {
         await seed([sync("a")]);
         let seen: string[] = [];
         const written = await syncRepository.update("env", (current) => {
            seen = current.map((s) => s.name);
            return [sync("b")];
         });
         expect(written?.map((s) => s.name)).toEqual(["b"]);
         expect(seen).toEqual(["a"]);
         expect(
            (await repository.listSyncs(environmentId)).map((s) => s.name),
         ).toEqual(["b"]);
      });

      it("writes nothing, and says so, for an environment with no row", async () => {
         expect(await seed([sync("a")], "nope")).toBeUndefined();
         expect(await syncRows()).toBe(0);
      });

      it("writes nothing when decide throws", async () => {
         await seed([sync("a")]);
         await expect(
            syncRepository.update("env", () => {
               throw new Error("refused");
            }),
         ).rejects.toThrow("refused");
         expect(await repository.listSyncs(environmentId)).toHaveLength(1);
      });

      it("reads inside its transaction: a call started right after another sees what that one wrote", async () => {
         const seen: string[][] = [];
         const decide = (name: string) => (current: { name: string }[]) => {
            seen.push(current.map((s) => s.name));
            return [sync(name)];
         };
         // Neither is awaited before the other starts.
         await Promise.all([
            syncRepository.update("env", decide("first")),
            syncRepository.update("env", decide("second")),
         ]);
         expect(seen).toEqual([[], ["first"]]);
      });
   });
});
