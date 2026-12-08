// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   QUARANTINE_DIR,
   quarantineStore,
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
      // Not the store's fault: a fresh store would fail the same way.
      'Failed to initialize DuckDB: IO Error: Cannot open file "/r/publisher.db": Permission denied',
      'Failed to initialize DuckDB: IO Error: Could not write file "/r/publisher.db.wal": No space left on device',
      "Failed to initialize DuckDB: Out of Memory Error: could not allocate block of size 256 KiB",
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

   it("moves publisher.db, its log and publisher_data into one dated folder", async () => {
      writeStore();

      const moved = await quarantineStore(
         root,
         new Date("2026-12-08T10:00:00Z"),
      );

      expect(moved.dir).toBe(
         path.join(root, QUARANTINE_DIR, "2026-12-08T10-00-00-000Z"),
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
      expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(false);
      expect(fs.existsSync(path.join(root, "publisher.db.wal"))).toBe(false);
      expect(fs.existsSync(path.join(root, "publisher_data"))).toBe(false);
      expect(moved.moved.sort()).toEqual([
         "publisher.db",
         "publisher.db.wal",
         "publisher_data",
      ]);
   });

   it("moves only what is there", async () => {
      fs.writeFileSync(path.join(root, "publisher.db"), "db");

      const moved = await quarantineStore(
         root,
         new Date("2026-12-08T10:00:00Z"),
      );

      expect(moved.moved).toEqual(["publisher.db"]);
      expect(fs.readdirSync(moved.dir)).toEqual(["publisher.db"]);
   });

   it("keeps only the newest quarantine, so the root's disk use stays bounded", async () => {
      writeStore();
      const first = await quarantineStore(
         root,
         new Date("2026-12-08T10:00:00Z"),
      );
      writeStore();

      const second = await quarantineStore(
         root,
         new Date("2026-12-08T11:00:00Z"),
      );

      expect(fs.existsSync(first.dir)).toBe(false);
      expect(fs.readdirSync(path.join(root, QUARANTINE_DIR))).toEqual([
         path.basename(second.dir),
      ]);
   });

   it("leaves the rest of the root alone", async () => {
      writeStore();
      fs.writeFileSync(path.join(root, "publisher.config.json"), "{}");

      await quarantineStore(root, new Date("2026-12-08T10:00:00Z"));

      expect(fs.readdirSync(root).sort()).toEqual([
         QUARANTINE_DIR,
         "publisher.config.json",
      ]);
   });
});
