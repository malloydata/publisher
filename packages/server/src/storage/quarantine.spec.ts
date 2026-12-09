// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   QUARANTINE_DIR,
   QUARANTINE_JOURNAL,
   QUARANTINE_LOCK,
   QuarantineRefusedError,
   quarantineStore,
   recoverInterruptedQuarantine,
   storeIdentity,
   unusableStoreReason,
   type UnusableStoreReason,
} from "./quarantine";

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

describe("quarantining the store", () => {
   let root: string;
   const at = (iso: string) => new Date(iso);
   const quarantineRoot = () => path.join(root, QUARANTINE_DIR);

   beforeEach(() => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "store-quarantine-"));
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

   const quarantine = (iso = "2026-12-08T10:00:00Z") =>
      quarantineStore(root, "unreadable", storeIdentity(root), at(iso));

   it("moves publisher.db, its log and publisher_data's entries into one dated folder", async () => {
      writeStore();

      const moved = await quarantine();

      expect(moved.dir).toBe(
         path.join(quarantineRoot(), "2026-12-08T10-00-00-000Z"),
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
      expect(fs.readdirSync(quarantineRoot())).toEqual([
         "2026-12-08T10-00-00-000Z",
      ]);
      expect(fs.existsSync(path.join(root, QUARANTINE_LOCK))).toBe(false);
   });

   it("moves only what is there", async () => {
      fs.writeFileSync(path.join(root, "publisher.db"), "db");

      const moved = await quarantine();

      expect(moved.moved).toEqual(["publisher.db"]);
      expect(fs.readdirSync(moved.dir)).toEqual(["publisher.db"]);
   });

   it("keeps only the newest quarantine, removing the older one once the new one is whole", async () => {
      writeStore();
      const first = await quarantine("2026-12-08T10:00:00Z");
      writeStore();

      const second = await quarantine("2026-12-08T11:00:00Z");

      expect(fs.existsSync(first.dir)).toBe(false);
      expect(fs.readdirSync(quarantineRoot())).toEqual([
         path.basename(second.dir),
      ]);
   });

   it("leaves the rest of the root alone", async () => {
      writeStore();
      fs.writeFileSync(path.join(root, "publisher.config.json"), "{}");

      await quarantine();

      expect(fs.readdirSync(root).sort()).toEqual([
         QUARANTINE_DIR,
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

      const refused = quarantineStore(root, "unreadable", failed);

      await expect(refused).rejects.toBeInstanceOf(QuarantineRefusedError);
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

         const refused = quarantineStore(root, "too_new", storeIdentity(root));

         await expect(refused).rejects.toMatchObject({ refusal: "store_held" });
         expect(fs.existsSync(db)).toBe(true);
         expect(fs.existsSync(quarantineRoot())).toBe(false);
         expect(fs.existsSync(path.join(root, QUARANTINE_LOCK))).toBe(false);
      } finally {
         holder.kill();
         await holder.exited;
      }
   });

   it("refuses while a live process holds the root's quarantine lock", async () => {
      writeStore();
      fs.writeFileSync(path.join(root, QUARANTINE_LOCK), String(process.pid));

      await expect(quarantine()).rejects.toMatchObject({
         refusal: "quarantine_busy",
      });
      expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(true);
   });

   it("takes over a lock its holder left behind", async () => {
      writeStore();
      // A pid no process has: the holder is gone.
      fs.writeFileSync(path.join(root, QUARANTINE_LOCK), "2147483646");

      const moved = await quarantine();

      expect(moved.moved).toContain("publisher.db");
      expect(fs.existsSync(path.join(root, QUARANTINE_LOCK))).toBe(false);
   });

   describe("a quarantine a boot started and did not finish", () => {
      function interruptedAfterTheDatabase(): string {
         writeStore();
         const dir = path.join(quarantineRoot(), "2026-12-08T10-00-00-000Z");
         fs.mkdirSync(dir, { recursive: true });
         fs.writeFileSync(
            path.join(quarantineRoot(), QUARANTINE_JOURNAL),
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
         fs.mkdirSync(path.join(quarantineRoot(), "2026-12-01T00-00-00-000Z"));

         const recovered = await recoverInterruptedQuarantine(root);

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
         // Closed: the journal and the older quarantine are gone.
         expect(fs.readdirSync(quarantineRoot())).toEqual([path.basename(dir)]);
         expect(fs.existsSync(path.join(root, "publisher.db.wal"))).toBe(false);
      });

      it("is finished even when its journal cannot be read", async () => {
         interruptedAfterTheDatabase();
         fs.writeFileSync(
            path.join(quarantineRoot(), QUARANTINE_JOURNAL),
            "{not json",
         );

         const recovered = await recoverInterruptedQuarantine(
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

         expect(await recoverInterruptedQuarantine(root)).toBeUndefined();
         expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(true);
      });
   });
});
