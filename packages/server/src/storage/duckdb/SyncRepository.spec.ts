// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import type { ResourceRepository, SyncInput } from "../DatabaseInterface";
import { createDuckDBRepository } from "./DuckDBRepository";
import { DuckDBConnection } from "./DuckDBConnection";
import { initializeSchema } from "./schema";
import { SyncRepository } from "./SyncRepository";

let dir: string;
let db: DuckDBConnection;
let repository: ResourceRepository;
let syncRepository: SyncRepository;
let environmentId: string;

beforeEach(async () => {
   dir = await fs.mkdtemp(path.join(os.tmpdir(), "sync-repo-"));
   db = new DuckDBConnection(path.join(dir, "test.db"));
   await db.initialize();
   await initializeSchema(db);
   repository = createDuckDBRepository(db);
   syncRepository = new SyncRepository(db);
   environmentId = (
      await repository.createEnvironment({ name: "env", path: "/tmp/env" })
   ).id;
});
afterEach(async () => {
   await db.close();
   await fs.rm(dir, { recursive: true, force: true });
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
   const [row] = await db.all<{ n: number }>("SELECT count(*) AS n FROM syncs");
   return Number(row.n);
}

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
