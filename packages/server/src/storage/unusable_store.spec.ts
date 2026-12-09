// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   UNUSABLE_DIR,
   SET_ASIDE_JOURNAL,
   SET_ASIDE_LOCK,
   SetAsideRefusedError,
   setAsideStore,
   recoverInterruptedSetAside,
   storeIdentity,
   StoreUnusableError,
   unusableStoreReason,
   unusableStoreRemedy,
   type UnusableStoreReason,
} from "./unusable_store";

function coded(code: string): Error {
   return Object.assign(new Error(`refused: ${code}`), { code });
}

describe("which refusals mean the store itself cannot be used", () => {
   const RUNNER_REFUSALS: [string, UnusableStoreReason][] = [
      ["PUBLISHER_STORE_TOO_NEW", "too_new"],
      ["PUBLISHER_STORE_MIGRATION_CHANGED", "migration_changed"],
      ["PUBLISHER_STORE_SCHEMA_MISMATCH", "schema_mismatch"],
   ];
   for (const [code, reason] of RUNNER_REFUSALS) {
      it(`the migration runner's ${code} is ${reason}`, () => {
         expect(unusableStoreReason(coded(code))).toBe(reason);
      });
   }

   it.each([
      'Failed to initialize DuckDB: IO Error: The file "/r/publisher.db" exists, but it is not a valid DuckDB database file!',
      'Failed to initialize DuckDB: IO Error: Could not read enough bytes from file "/r/publisher.db": attempted to read 4096 bytes',
      "Failed to initialize DuckDB: IO Error: Corrupt database file: computed checksum 1 does not match stored checksum 2 in block at location 3",
      'Failed to initialize DuckDB: Failure while replaying WAL file "/r/publisher.db.wal": Corrupt WAL file: entry size exceeded remaining data in file',
   ])("DuckDB's damaged-file error is unreadable: %s", (message) => {
      expect(unusableStoreReason(new Error(message))).toBe("unreadable");
   });

   it.each([
      // Another process holds the store: moving it would pull it from under that process.
      'Failed to initialize DuckDB: IO Error: Could not set lock on file "/r/publisher.db": Conflicting lock is held in /usr/bin/bun (PID 42). See also https://duckdb.org/docs/connect/concurrency',
      // Not the store's fault: a fresh store would fail the same way, or a retry would not.
      'Failed to initialize DuckDB: IO Error: Cannot open file "/r/publisher.db": Permission denied',
      'Failed to initialize DuckDB: IO Error: Could not write file "/r/publisher.db.wal": No space left on device',
      "Failed to initialize DuckDB: Out of Memory Error: could not allocate block of size 256 KiB",
      // DuckDB wraps resource failures during replay in the same words as damage.
      'Failed to initialize DuckDB: Failure while replaying WAL file "/r/publisher.db.wal": Out of Memory Error: could not allocate block of size 256 KiB',
      "something else entirely",
   ])("is not, and refuses as before: %s", (message) => {
      expect(unusableStoreReason(new Error(message))).toBeUndefined();
   });

   it("a lock beside a damaged-file message is still a lock", () => {
      expect(
         unusableStoreReason(
            new Error(
               'Could not set lock on file "/r/publisher.db": not a valid DuckDB database file',
            ),
         ),
      ).toBeUndefined();
   });

   it("a code-less value is not", () => {
      expect(unusableStoreReason(undefined)).toBeUndefined();
      expect(unusableStoreReason("PUBLISHER_STORE_TOO_NEW")).toBeUndefined();
   });
});

describe("setting the store aside", () => {
   let root: string;
   const at = (iso: string) => new Date(iso);
   const unusableRoot = () => path.join(root, UNUSABLE_DIR);

   beforeEach(() => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "store-set-aside-"));
   });
   afterEach(() => fs.rmSync(root, { recursive: true, force: true }));

   function writeStore(): void {
      fs.writeFileSync(path.join(root, "publisher.db"), "db");
      fs.writeFileSync(path.join(root, "publisher.db.wal"), "wal");
      fs.mkdirSync(path.join(root, "publisher_data", "env1", "pkg"), {
         recursive: true,
      });
      fs.writeFileSync(
         path.join(root, "publisher_data", "env1", "pkg", "model.malloy"),
         "source: s is duckdb.sql('select 1')",
      );
   }

   const setAside = (iso = "2026-12-08T10:00:00Z") =>
      setAsideStore(root, "unreadable", storeIdentity(root), at(iso));

   it("moves publisher.db, its log and publisher_data's entries into one dated folder", async () => {
      writeStore();

      const moved = await setAside();

      expect(moved.dir).toBe(
         path.join(unusableRoot(), "2026-12-08T10-00-00-000Z"),
      );
      expect(fs.readdirSync(moved.dir).sort()).toEqual([
         "publisher.db",
         "publisher.db.wal",
         "publisher_data",
      ]);
      expect(
         fs.readFileSync(
            path.join(
               moved.dir,
               "publisher_data",
               "env1",
               "pkg",
               "model.malloy",
            ),
            "utf8",
         ),
      ).toContain("duckdb.sql");
      expect(moved.moved).toEqual([
         "publisher.db",
         "publisher.db.wal",
         "publisher_data/env1",
      ]);
      expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(false);
      expect(fs.existsSync(path.join(root, "publisher.db.wal"))).toBe(false);
      // publisher_data can be a mount point, which cannot be renamed or removed: it stays, emptied.
      expect(fs.readdirSync(path.join(root, "publisher_data"))).toEqual([]);
      // The transition is closed: no journal, no lock.
      expect(fs.readdirSync(unusableRoot())).toEqual([
         "2026-12-08T10-00-00-000Z",
      ]);
      expect(fs.existsSync(path.join(root, SET_ASIDE_LOCK))).toBe(false);
   });

   it("moves only what is there", async () => {
      fs.writeFileSync(path.join(root, "publisher.db"), "db");

      const moved = await setAside();

      expect(moved.moved).toEqual(["publisher.db"]);
      expect(fs.readdirSync(moved.dir)).toEqual(["publisher.db"]);
   });

   it("keeps only the newest store set aside, removing the older one once the new one is whole", async () => {
      writeStore();
      const first = await setAside("2026-12-08T10:00:00Z");
      writeStore();

      const second = await setAside("2026-12-08T11:00:00Z");

      expect(fs.existsSync(first.dir)).toBe(false);
      expect(fs.readdirSync(unusableRoot())).toEqual([
         path.basename(second.dir),
      ]);
   });

   it("leaves the rest of the root alone", async () => {
      writeStore();
      fs.writeFileSync(path.join(root, "publisher.config.json"), "{}");

      await setAside();

      expect(fs.readdirSync(root).sort()).toEqual([
         UNUSABLE_DIR,
         "publisher.config.json",
         "publisher_data",
      ]);
   });

   it("refuses, moving nothing, when the files are no longer the ones that failed", async () => {
      writeStore();
      const failed = storeIdentity(root);
      // Another process put a store of its own at the root since the failed open.
      fs.rmSync(path.join(root, "publisher.db"));
      fs.writeFileSync(path.join(root, "publisher.db"), "someone else's");

      const refused = setAsideStore(root, "unreadable", failed);

      await expect(refused).rejects.toBeInstanceOf(SetAsideRefusedError);
      await expect(refused).rejects.toMatchObject({ refusal: "store_changed" });
      expect(fs.readFileSync(path.join(root, "publisher.db"), "utf8")).toBe(
         "someone else's",
      );
      expect(fs.existsSync(path.join(root, "publisher_data", "env1"))).toBe(
         true,
      );
   });

   it("refuses, moving nothing, while another process has the store open", async () => {
      const db = path.join(root, "publisher.db");
      const script = `
         const { DuckDBInstance } = await import("@duckdb/node-api");
         const instance = await DuckDBInstance.create(process.argv[1]);
         const connection = await instance.connect();
         await connection.run("CREATE TABLE IF NOT EXISTS t AS SELECT 1 AS x");
         console.log("holding");
         await new Promise((resolve) => setTimeout(resolve, 30_000));
      `;
      const holder = Bun.spawn(["bun", "-e", script, db], {
         cwd: path.join(import.meta.dir, "..", ".."),
         stdout: "pipe",
         stderr: "ignore",
      });
      try {
         const reader = holder.stdout.getReader();
         const { value } = await reader.read();
         expect(new TextDecoder().decode(value)).toContain("holding");

         const refused = setAsideStore(root, "too_new", storeIdentity(root));

         await expect(refused).rejects.toMatchObject({ refusal: "store_held" });
         expect(fs.existsSync(db)).toBe(true);
         expect(fs.existsSync(unusableRoot())).toBe(false);
         expect(fs.existsSync(path.join(root, SET_ASIDE_LOCK))).toBe(false);
      } finally {
         holder.kill();
         await holder.exited;
      }
   });

   it("refuses while a live process holds the root's set-aside lock", async () => {
      writeStore();
      fs.writeFileSync(path.join(root, SET_ASIDE_LOCK), String(process.pid));

      await expect(setAside()).rejects.toMatchObject({
         refusal: "set_aside_busy",
      });
      expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(true);
   });

   it("takes over a lock its holder left behind", async () => {
      writeStore();
      // A pid no process has: the holder is gone.
      fs.writeFileSync(path.join(root, SET_ASIDE_LOCK), "2147483646");

      const moved = await setAside();

      expect(moved.moved).toContain("publisher.db");
      expect(fs.existsSync(path.join(root, SET_ASIDE_LOCK))).toBe(false);
   });

   describe("a set-aside a boot started and did not finish", () => {
      function interruptedAfterTheDatabase(): string {
         writeStore();
         const dir = path.join(unusableRoot(), "2026-12-08T10-00-00-000Z");
         fs.mkdirSync(dir, { recursive: true });
         fs.writeFileSync(
            path.join(unusableRoot(), SET_ASIDE_JOURNAL),
            JSON.stringify({ dir: path.basename(dir), reason: "too_new" }),
         );
         // It stopped after moving publisher.db and before the rest.
         fs.renameSync(
            path.join(root, "publisher.db"),
            path.join(dir, "publisher.db"),
         );
         return dir;
      }

      it("is finished into the folder it named, and reported as recovered", async () => {
         const dir = interruptedAfterTheDatabase();
         fs.mkdirSync(path.join(unusableRoot(), "2026-12-01T00-00-00-000Z"));

         const recovered = await recoverInterruptedSetAside(root);

         expect(recovered).toEqual({
            reason: "too_new",
            dir,
            moved: ["publisher.db.wal", "publisher_data/env1"],
            recovered: true,
         });
         expect(fs.readdirSync(dir).sort()).toEqual([
            "publisher.db",
            "publisher.db.wal",
            "publisher_data",
         ]);
         // Closed: the journal and the older store set aside are gone.
         expect(fs.readdirSync(unusableRoot())).toEqual([path.basename(dir)]);
         expect(fs.existsSync(path.join(root, "publisher.db.wal"))).toBe(false);
      });

      it("is finished even when its journal cannot be read", async () => {
         interruptedAfterTheDatabase();
         fs.writeFileSync(
            path.join(unusableRoot(), SET_ASIDE_JOURNAL),
            "{not json",
         );

         const recovered = await recoverInterruptedSetAside(
            root,
            at("2026-12-08T12:00:00Z"),
         );

         expect(recovered?.reason).toBe("unreadable");
         expect(recovered?.moved).toEqual([
            "publisher.db.wal",
            "publisher_data/env1",
         ]);
      });

      it("is nothing to do without a journal", async () => {
         writeStore();

         expect(await recoverInterruptedSetAside(root)).toBeUndefined();
         expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(true);
      });
   });
});

describe("what a boot that cannot use its store tells the operator", () => {
   it("names the reason in words and in a code, with the error it failed with", () => {
      const error = new StoreUnusableError(
         "too_new",
         "PUBLISHER_STORE_TOO_NEW: 9999_from_the_future",
         unusableStoreRemedy("too_new", "refuse"),
      );
      expect(error.code).toBe("PUBLISHER_STORE_TOO_NEW");
      expect(error.message).toStartWith(
         "publisher.db cannot be used (PUBLISHER_STORE_TOO_NEW): a newer release migrated it past what this release reads (PUBLISHER_STORE_TOO_NEW: 9999_from_the_future). To recover: ",
      );
      expect(new StoreUnusableError("unreadable", "x", "y").code).toBe(
         "PUBLISHER_STORE_UNREADABLE",
      );
   });

   it("too new: the release that migrated it, recreate, or --initialize-storage", () => {
      expect(unusableStoreRemedy("too_new", "refuse")).toBe(
         "To recover: run the release that migrated it, or a newer one (its release notes name the migration); or set store.onUnusable=recreate to set this store aside and start on an empty one; or start once with --initialize-storage, which rebuilds the store from the config and discards what was created through the API.",
      );
   });

   it("unreadable: a backup, recreate, or moving the files; not --initialize-storage, which must open the store", () => {
      const remedy = unusableStoreRemedy("unreadable", "refuse");
      expect(remedy).toContain(
         "restore a backup of publisher.db taken together with its .wal",
      );
      expect(remedy).toContain("store.onUnusable=recreate");
      expect(remedy).toContain(
         "move publisher.db and its .wal out of the server root",
      );
      expect(remedy).toContain("--initialize-storage cannot help");
   });

   it("a changed migration or a schema mismatch: never recreate, which would hide a broken release", () => {
      for (const reason of ["migration_changed", "schema_mismatch"] as const) {
         for (const mode of ["refuse", "recreate"] as const) {
            const remedy = unusableStoreRemedy(reason, mode);
            expect(remedy).not.toContain("set store.onUnusable=recreate");
            expect(remedy).toContain(
               "store.onUnusable=recreate does not act on this",
            );
            expect(remedy).toContain("--initialize-storage");
         }
      }
   });

   it("under recreate, says why the store could not be set aside, and drops recreate from the options", () => {
      const remedy = unusableStoreRemedy("too_new", "recreate", "store_held");
      expect(remedy).toStartWith(
         "store.onUnusable=recreate could not set it aside (store_held). To recover: ",
      );
      expect(remedy).not.toContain("set store.onUnusable=recreate");
   });
});
