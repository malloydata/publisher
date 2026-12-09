// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

// `store.onUnusable`: what a boot does with a publisher.db it cannot use.
// `refuse` (the default) leaves the server up and not ready with the files
// untouched; `quarantine` moves the store aside and starts on an empty one, for
// a deployment whose store is a projection an orchestrator re-places.

import { DuckDBInstance } from "@duckdb/node-api";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { logger } from "../logger";
import { QUARANTINE_DIR, QUARANTINE_JOURNAL } from "../storage/quarantine";
import { resetInstrumentsForTesting } from "../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../test_helpers/metrics_harness";
import { installSettings } from "../test_helpers/settings_env";
import { startedStore } from "../test_helpers/started_store";
import { EnvironmentStore } from "./environment_store";

const QUARANTINES = "publisher_store_quarantines_total";

interface StoreInternals {
   initError: string | null;
   isInitialized: boolean;
   storageManager: { close(): Promise<void> };
}

describe("a boot that cannot use publisher.db", () => {
   let root: string;
   let db: string;
   let store: EnvironmentStore | undefined;
   let restoreSettings: (() => void) | undefined;
   let harness: MetricsHarness;

   beforeEach(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "store-unusable-")),
      );
      db = path.join(root, "publisher.db");
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });

   afterEach(async () => {
      await closeStore();
      restoreSettings?.();
      restoreSettings = undefined;
      await harness.shutdown();
      resetInstrumentsForTesting();
      fs.rmSync(root, { recursive: true, force: true });
   });

   async function boot(onUnusable?: string): Promise<StoreInternals> {
      restoreSettings?.();
      restoreSettings = installSettings({
         cwd: root,
         env: onUnusable ? { PUBLISHER_STORE_ON_UNUSABLE: onUnusable } : {},
      }).restore;
      store = startedStore(new EnvironmentStore(root));
      await store.finishedInitialization;
      return store as unknown as StoreInternals;
   }

   async function closeStore(): Promise<void> {
      if (!store) return;
      await (store as unknown as StoreInternals).storageManager.close();
      store = undefined;
   }

   /** A publisher.db DuckDB refuses to open, and a package tree beside it. */
   function writeDamagedStore(): void {
      fs.writeFileSync(db, Buffer.alloc(16_384, 0x5a));
      fs.mkdirSync(path.join(root, "publisher_data", "env1"), {
         recursive: true,
      });
      fs.writeFileSync(path.join(root, "publisher_data", "env1", "kept"), "x");
   }

   /** A valid store whose ledger records a migration this release cannot read. */
   async function writeTooNewStore(): Promise<void> {
      await boot();
      await closeStore();
      const instance = await DuckDBInstance.create(db);
      const connection = await instance.connect();
      await connection.run(
         "INSERT INTO schema_migrations VALUES (9999, '9999_from_the_future', 'sha256:0', false, now())",
      );
      connection.closeSync();
      instance.closeSync();
   }

   it("refuses by default, and leaves the files as they were", async () => {
      writeDamagedStore();
      const before = fs.readFileSync(db);

      const booted = await boot();

      expect(booted.isInitialized).toBe(false);
      expect(booted.initError).toMatch(/not a valid DuckDB database file/);
      expect(fs.readFileSync(db).equals(before)).toBe(true);
      expect(fs.existsSync(path.join(root, QUARANTINE_DIR))).toBe(false);
      expect(
         await harness.collectCounter(QUARANTINES, { reason: "unreadable" }),
      ).toBe(0);
   });

   it("with quarantine, moves a damaged store aside and starts on an empty one", async () => {
      writeDamagedStore();
      const before = fs.readFileSync(db);
      const warn = spyOn(logger, "warn");

      const booted = await boot("quarantine");

      expect(booted.initError).toBeNull();
      expect(booted.isInitialized).toBe(true);
      const [moved] = fs.readdirSync(path.join(root, QUARANTINE_DIR));
      const dir = path.join(root, QUARANTINE_DIR, moved);
      expect(
         fs.readFileSync(path.join(dir, "publisher.db")).equals(before),
      ).toBe(true);
      expect(
         fs.readFileSync(
            path.join(dir, "publisher_data", "env1", "kept"),
            "utf8",
         ),
      ).toBe("x");
      // The new store is a real one, and the old package tree did not come back.
      expect(fs.readFileSync(db).equals(before)).toBe(false);
      expect(
         fs.existsSync(path.join(root, "publisher_data", "env1", "kept")),
      ).toBe(false);
      expect(
         await harness.collectCounter(QUARANTINES, { reason: "unreadable" }),
      ).toBe(1);
      expect(
         await harness.collectCounter(QUARANTINES, { reason: "too_new" }),
      ).toBe(0);
      expect(warn).toHaveBeenCalledWith(
         "publisher.db could not be used; moved it aside",
         expect.objectContaining({
            code: "store_quarantined",
            reason: "unreadable",
            quarantine: dir,
         }),
      );
      warn.mockRestore();
   });

   it("with quarantine, moves aside a store a newer release migrated past what this one reads", async () => {
      await writeTooNewStore();

      const booted = await boot("quarantine");

      expect(booted.isInitialized).toBe(true);
      expect(
         await harness.collectCounter(QUARANTINES, { reason: "too_new" }),
      ).toBe(1);
      expect(fs.readdirSync(path.join(root, QUARANTINE_DIR))).toHaveLength(1);
   });

   it("finishes a quarantine an earlier boot left half done, before it opens a store, even with the default", async () => {
      writeDamagedStore();
      const dir = path.join(root, QUARANTINE_DIR, "2026-12-08T10-00-00-000Z");
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(
         path.join(root, QUARANTINE_DIR, QUARANTINE_JOURNAL),
         JSON.stringify({ dir: path.basename(dir), reason: "unreadable" }),
      );
      // The earlier boot stopped after moving publisher_data's entries, before the database.
      fs.mkdirSync(path.join(dir, "publisher_data"));
      fs.renameSync(
         path.join(root, "publisher_data", "env1"),
         path.join(dir, "publisher_data", "env1"),
      );
      const damaged = fs.readFileSync(db);

      const booted = await boot();

      expect(booted.isInitialized).toBe(true);
      expect(
         fs.readFileSync(path.join(dir, "publisher.db")).equals(damaged),
      ).toBe(true);
      expect(fs.readdirSync(path.join(root, QUARANTINE_DIR))).toEqual([
         path.basename(dir),
      ]);
      expect(
         await harness.collectCounter(QUARANTINES, { reason: "unreadable" }),
      ).toBe(1);
   });

   it("refuses a too-new store by default", async () => {
      await writeTooNewStore();

      const booted = await boot();

      expect(booted.isInitialized).toBe(false);
      expect(booted.initError).toMatch(/PUBLISHER_STORE_TOO_NEW|newer/);
      expect(fs.existsSync(path.join(root, QUARANTINE_DIR))).toBe(false);
   });

   it("with quarantine, opens a healthy store as is", async () => {
      await boot();
      await closeStore();

      const booted = await boot("quarantine");

      expect(booted.isInitialized).toBe(true);
      expect(fs.existsSync(path.join(root, QUARANTINE_DIR))).toBe(false);
   });
});
