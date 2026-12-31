// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

// What opening publisher.db says about how the previous process left it. A
// store closed cleanly is checkpointed and its write-ahead log removed; one
// left by a process that exited without closing it (SIGKILL, a crash, or a
// shutdown that skipped the close) still has its `.wal`, which DuckDB replays.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { existsSync, writeFileSync } from "fs";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { logger } from "../logger";
import { resetInstrumentsForTesting } from "../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../test_helpers/metrics_harness";
import {
   DuckDBConnection,
   StoreCloseIncompleteError,
} from "./duckdb/DuckDBConnection";
import { StorageManager } from "./StorageManager";

const OPENS = "publisher_store_opens_total";

/** Write to `dbPath` in another process and exit without closing it. */
async function leaveUnclosed(dbPath: string): Promise<void> {
   const script = `
      const { DuckDBInstance } = await import("@duckdb/node-api");
      const instance = await DuckDBInstance.create(process.argv[1]);
      const connection = await instance.connect();
      await connection.run("CREATE TABLE left_behind AS SELECT 42 AS answer");
      process.exit(0);
   `;
   const child = Bun.spawn(["bun", "-e", script, dbPath], {
      cwd: path.join(import.meta.dir, "..", ".."),
      stdout: "ignore",
      stderr: "pipe",
   });
   const code = await child.exited;
   if (code !== 0) {
      throw new Error(await new Response(child.stderr).text());
   }
}

describe("opening publisher.db reports how the previous process left it", () => {
   let dir: string;
   let dbPath: string;
   let harness: MetricsHarness;
   let manager: StorageManager | null;

   beforeEach(async () => {
      dir = await fs.mkdtemp(path.join(os.tmpdir(), "store-previous-close-"));
      dbPath = path.join(dir, "publisher.db");
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      manager = null;
   });

   afterEach(async () => {
      await manager?.close();
      await harness.shutdown();
      resetInstrumentsForTesting();
      await fs.rm(dir, { recursive: true, force: true });
   });

   async function open(): Promise<StorageManager> {
      manager = new StorageManager({
         type: "duckdb",
         duckdb: { path: dbPath },
      });
      await manager.initialize();
      return manager;
   }

   it("counts a new store as having no previous process", async () => {
      await open();

      expect(
         await harness.collectCounter(OPENS, { previous_close: "none" }),
      ).toBe(1);
      expect(
         await harness.collectCounter(OPENS, { previous_close: "unclean" }),
      ).toBe(0);
   });

   it("counts a store that was closed as no_wal, and leaves no log behind", async () => {
      await (await open()).close();
      manager = null;
      expect(existsSync(`${dbPath}.wal`)).toBe(false);

      await open();

      expect(
         await harness.collectCounter(OPENS, { previous_close: "no_wal" }),
      ).toBe(1);
      expect(
         await harness.collectCounter(OPENS, { previous_close: "unclean" }),
      ).toBe(0);
   });

   it("a close that arrives while the store opens waits for the open, and closes what it opened", async () => {
      // A SIGTERM during startup: close() used to find no handle yet, report a
      // clean close, and leave the opening handle and its log behind.
      manager = new StorageManager({
         type: "duckdb",
         duckdb: { path: dbPath },
      });
      const opening = manager.initialize();
      const closing = manager.close();

      await opening;
      await closing;

      expect(() => manager?.getDuckDbConnection()).toThrow();
      expect(existsSync(`${dbPath}.wal`)).toBe(false);
   });

   it("a close after a failed startup whose own cleanup failed reports that failure, not a clean close", async () => {
      writeFileSync(dbPath, Buffer.alloc(16_384, 0x5a));
      const cleanup = new StoreCloseIncompleteError("the checkpoint failed");
      const close = spyOn(DuckDBConnection.prototype, "close");
      close.mockRejectedValueOnce(cleanup);
      try {
         manager = new StorageManager({
            type: "duckdb",
            duckdb: { path: dbPath },
         });
         await expect(manager.initialize()).rejects.toThrow(
            "not a valid DuckDB database file",
         );

         await expect(manager.close()).rejects.toBe(cleanup);
         // Reported once: a later close has nothing left to say.
         await expect(manager.close()).resolves.toBeUndefined();
      } finally {
         close.mockRestore();
      }
   });

   it("a close after a failed startup whose cleanup succeeded is a no-op", async () => {
      writeFileSync(dbPath, Buffer.alloc(16_384, 0x5a));
      manager = new StorageManager({
         type: "duckdb",
         duckdb: { path: dbPath },
      });
      await expect(manager.initialize()).rejects.toThrow();

      await expect(manager.close()).resolves.toBeUndefined();
   });

   it("counts a store left unclosed, says so, and still replays what the log held", async () => {
      await leaveUnclosed(dbPath);
      expect(existsSync(`${dbPath}.wal`)).toBe(true);
      const warn = spyOn(logger, "warn");

      const opened = await open();

      expect(
         await harness.collectCounter(OPENS, { previous_close: "unclean" }),
      ).toBe(1);
      expect(warn).toHaveBeenCalledWith(
         "publisher.db was not closed by the previous process; replaying its write-ahead log",
         expect.objectContaining({ code: "store_not_closed" }),
      );
      const rows = await opened
         .getDuckDbConnection()
         .all("SELECT answer FROM left_behind");
      expect(rows).toEqual([{ answer: 42 }]);
      warn.mockRestore();
   });
});
