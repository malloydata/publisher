// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

// `store.onUnusable`: what a boot does with a publisher.db it cannot use.
// `refuse` (the default) fails startup with the reason and the ways to recover,
// the files untouched;
// `recreate` says why the store is unusable, sets it aside and starts on an
// empty one, for a deployment whose store is a projection an orchestrator
// re-places. A changed migration or a schema mismatch fail under either.

import { DuckDBInstance } from "@duckdb/node-api";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { Client } from "pg";
import { logger } from "../../logger";
import { UNUSABLE_DIR, SET_ASIDE_JOURNAL } from "../../storage/unusable_store";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { EnvironmentStore } from "./environment_store";

const RECREATIONS = "publisher_store_recreations_total";

interface StoreInternals {
   initError: string | null;
   isInitialized: boolean;
   storeUnusable?: { code: string; reason: string; remedy: string };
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

   async function boot(
      onUnusable?: string,
      env: Record<string, string> = {},
   ): Promise<StoreInternals> {
      restoreSettings?.();
      restoreSettings = installSettings({
         cwd: root,
         env: {
            ...(onUnusable ? { PUBLISHER_STORE_ON_UNUSABLE: onUnusable } : {}),
            ...env,
         },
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

   it("fails startup by default, naming the reason and the ways to recover, and leaves the files as they were", async () => {
      writeDamagedStore();
      const before = fs.readFileSync(db);

      const booted = await boot();

      expect(booted.isInitialized).toBe(false);
      expect(booted.storeUnusable?.code).toBe("PUBLISHER_STORE_UNREADABLE");
      expect(booted.initError).toMatch(/not a valid DuckDB database file/);
      expect(booted.initError).toContain("DuckDB cannot read it");
      expect(booted.initError).toContain(
         "To recover: restore the whole backup set",
      );
      expect(booted.initError).toContain("store.onUnusable=recreate");
      expect(fs.readFileSync(db).equals(before)).toBe(true);
      expect(fs.existsSync(path.join(root, UNUSABLE_DIR))).toBe(false);
      expect(
         await harness.collectCounter(RECREATIONS, { reason: "unreadable" }),
      ).toBe(0);
   });

   it("with recreate, says why the store is unusable, sets it aside and starts on an empty one", async () => {
      writeDamagedStore();
      const before = fs.readFileSync(db);
      const warn = spyOn(logger, "warn");
      try {
         const booted = await boot("recreate");

         expect(booted.initError).toBeNull();
         expect(booted.isInitialized).toBe(true);
         const [moved] = fs.readdirSync(path.join(root, UNUSABLE_DIR));
         const dir = path.join(root, UNUSABLE_DIR, moved);
         expect(
            fs.readFileSync(path.join(dir, "publisher.db")).equals(before),
         ).toBe(true);
         expect(
            fs.readFileSync(
               path.join(
                  root,
                  "publisher_data",
                  UNUSABLE_DIR,
                  moved,
                  "env1",
                  "kept",
               ),
               "utf8",
            ),
         ).toBe("x");
         // The new store is a real one, and the old package tree did not come back.
         // Closed first: on Windows nothing else may open a file DuckDB holds.
         await closeStore();
         expect(fs.readFileSync(db).equals(before)).toBe(false);
         expect(
            fs.existsSync(path.join(root, "publisher_data", "env1", "kept")),
         ).toBe(false);
         expect(
            await harness.collectCounter(RECREATIONS, { reason: "unreadable" }),
         ).toBe(1);
         expect(
            await harness.collectCounter(RECREATIONS, { reason: "too_new" }),
         ).toBe(0);
         expect(warn).toHaveBeenCalledWith(
            expect.stringMatching(
               /^publisher\.db cannot be used: DuckDB cannot read it .*not a valid DuckDB database file.*\. Recreating it: set aside in .*, starting on an empty store\.$/s,
            ),
            expect.objectContaining({
               code: "store_recreated",
               reason: "unreadable",
               setAside: dir,
            }),
         );
      } finally {
         warn.mockRestore();
      }
   });

   // The Postgres store opens first (its lock is what lets one process open
   // the store), so this needs one that answers: a schema of its own.
   it.skipIf(!process.env.PUBLISHER_TEST_POSTGRES_URL)(
      "with recreate and a Postgres catalog, moves nothing: the catalog's records still name the package files",
      async () => {
         writeDamagedStore();
         const before = fs.readFileSync(db);
         const schema = `unusable_spec_${process.pid}_${Date.now()}`;
         const admin = new Client({
            connectionString: process.env.PUBLISHER_TEST_POSTGRES_URL,
         });
         await admin.connect();
         await admin.query(`CREATE SCHEMA "${schema}"`);
         const url = new URL(process.env.PUBLISHER_TEST_POSTGRES_URL!);
         url.searchParams.set("options", `-c search_path=${schema}`);

         let booted: Awaited<ReturnType<typeof boot>>;
         try {
            booted = await boot("recreate", {
               PUBLISHER_STORE_BACKEND: "postgres",
               PUBLISHER_STORE_POSTGRES_URL: url.toString(),
            });
         } finally {
            await admin.query(`DROP SCHEMA "${schema}" CASCADE`);
            await admin.end();
         }

         expect(booted.isInitialized).toBe(false);
         expect(booted.storeUnusable?.code).toBe("PUBLISHER_STORE_UNREADABLE");
         expect(booted.initError).toContain("store.backend=postgres");
         expect(fs.readFileSync(db).equals(before)).toBe(true);
         expect(
            fs.readFileSync(
               path.join(root, "publisher_data", "env1", "kept"),
               "utf8",
            ),
         ).toBe("x");
         expect(fs.existsSync(path.join(root, UNUSABLE_DIR))).toBe(false);
      },
   );

   it("a Postgres URL set alone does not move the store: store.backend stays duckdb, and the URL is ignored with a warning", async () => {
      const warn = spyOn(logger, "warn");
      try {
         const booted = await boot(undefined, {
            PUBLISHER_STORE_POSTGRES_URL: "postgres://u:p@127.0.0.1:1/catalog",
         });
         expect(booted.isInitialized).toBe(true);
         expect(fs.existsSync(db)).toBe(true);
         expect(
            (warn.mock.calls as unknown[][]).some(
               (c) =>
                  (c[1] as { code?: string } | undefined)?.code ===
                  "store_postgres_url_ignored",
            ),
         ).toBe(true);
      } finally {
         warn.mockRestore();
      }
   });

   it("with recreate, sets aside a store a newer release migrated past what this one reads", async () => {
      await writeTooNewStore();

      const booted = await boot("recreate");

      expect(booted.isInitialized).toBe(true);
      expect(
         await harness.collectCounter(RECREATIONS, { reason: "too_new" }),
      ).toBe(1);
      expect(fs.readdirSync(path.join(root, UNUSABLE_DIR))).toHaveLength(1);
   });

   it("finishes a recreation an earlier boot left half done, before it opens a store, even with the default", async () => {
      writeDamagedStore();
      const dir = path.join(root, UNUSABLE_DIR, "2026-12-08T10-00-00-000Z");
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(
         path.join(root, UNUSABLE_DIR, SET_ASIDE_JOURNAL),
         JSON.stringify({ dir: path.basename(dir), reason: "unreadable" }),
      );
      // The earlier boot stopped where the mover can stop: publisher.db moved
      // (it goes first), the package tree still at the root.
      const damaged = fs.readFileSync(db);
      fs.renameSync(db, path.join(dir, "publisher.db"));

      const booted = await boot();

      // Finished before the new store opened: the tree joined the database,
      // and the root holds a new, empty store.
      expect(booted.isInitialized).toBe(true);
      expect(
         fs.readFileSync(path.join(dir, "publisher.db")).equals(damaged),
      ).toBe(true);
      expect(
         fs.readFileSync(
            path.join(
               root,
               "publisher_data",
               UNUSABLE_DIR,
               path.basename(dir),
               "env1",
               "kept",
            ),
            "utf8",
         ),
      ).toBe("x");
      expect(fs.existsSync(path.join(root, "publisher_data", "env1"))).toBe(
         false,
      );
      await closeStore();
      expect(fs.readFileSync(db).equals(damaged)).toBe(false);
      expect(fs.readdirSync(path.join(root, UNUSABLE_DIR))).toEqual([
         path.basename(dir),
      ]);
      expect(
         await harness.collectCounter(RECREATIONS, { reason: "unreadable" }),
      ).toBe(1);
   });

   it("does not move a store that was put back after a recreation stopped half way (#3551)", async () => {
      // A healthy store, as an operator restores one.
      await boot();
      await closeStore();
      const restored = fs.readFileSync(db);
      const dir = path.join(root, UNUSABLE_DIR, "2026-12-08T10-00-00-000Z");
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(path.join(dir, "publisher.db"), "the damaged copy");
      fs.writeFileSync(
         path.join(root, UNUSABLE_DIR, SET_ASIDE_JOURNAL),
         JSON.stringify({
            dir: path.basename(dir),
            reason: "unreadable",
            // The files that failed, which are not the ones here now.
            store: "1:2:16384:1765188000000|absent",
         }),
      );

      const booted = await boot();

      expect(booted.isInitialized).toBe(false);
      expect(booted.initError).toContain(
         "names a publisher.db that is not the one there now",
      );
      expect(fs.readFileSync(db).equals(restored)).toBe(true);
      expect(fs.readFileSync(path.join(dir, "publisher.db"), "utf8")).toBe(
         "the damaged copy",
      );
      expect(
         fs.existsSync(path.join(root, UNUSABLE_DIR, SET_ASIDE_JOURNAL)),
      ).toBe(true);
   });

   it("fails startup on a too-new store by default, pointing at the release that migrated it", async () => {
      await writeTooNewStore();

      const booted = await boot();

      expect(booted.isInitialized).toBe(false);
      expect(booted.storeUnusable?.code).toBe("PUBLISHER_STORE_TOO_NEW");
      expect(booted.initError).toContain(
         "a newer release migrated it past what this release reads",
      );
      expect(booted.initError).toContain(
         "run the release that migrated it, or a newer one",
      );
      expect(booted.initError).toContain("--initialize-storage");
      expect(fs.existsSync(path.join(root, UNUSABLE_DIR))).toBe(false);
   });

   it("with recreate, still fails startup on a migration that changed, and moves nothing", async () => {
      await boot();
      await closeStore();
      const instance = await DuckDBInstance.create(db);
      const connection = await instance.connect();
      await connection.run(
         "UPDATE schema_migrations SET checksum = 'sha256:edited' WHERE version = 1",
      );
      connection.closeSync();
      instance.closeSync();

      const booted = await boot("recreate");

      expect(booted.isInitialized).toBe(false);
      expect(booted.storeUnusable?.code).toBe(
         "PUBLISHER_STORE_MIGRATION_CHANGED",
      );
      expect(booted.initError).toContain(
         "store.onUnusable=recreate does not act on this",
      );
      expect(fs.existsSync(path.join(root, UNUSABLE_DIR))).toBe(false);
      expect(
         await harness.collectCounter(RECREATIONS, {
            reason: "migration_changed",
         }),
      ).toBe(0);
   });

   // The Postgres store opens first, so this needs one that answers: a schema of its own.
   it.skipIf(!process.env.PUBLISHER_TEST_POSTGRES_URL)(
      "with a Postgres catalog, keeps the local publisher.db in that directory, and recreate moves nothing there",
      async () => {
         const directory = path.join(
            root,
            "..",
            `${path.basename(root)}-store`,
         );
         const schema = `store_dir_spec_${process.pid}_${Date.now()}`;
         const admin = new Client({
            connectionString: process.env.PUBLISHER_TEST_POSTGRES_URL,
         });
         await admin.connect();
         await admin.query(`CREATE SCHEMA "${schema}"`);
         const url = new URL(process.env.PUBLISHER_TEST_POSTGRES_URL!);
         url.searchParams.set("options", `-c search_path=${schema}`);
         const env = {
            PUBLISHER_STORE_BACKEND: "postgres",
            PUBLISHER_STORE_POSTGRES_URL: url.toString(),
            PUBLISHER_STORE_ON_UNUSABLE: "recreate",
            PUBLISHER_STORE_DIRECTORY: directory,
         };
         try {
            const first = await boot(undefined, env);
            expect(first.initError).toBeNull();
            expect(fs.existsSync(path.join(directory, "publisher.db"))).toBe(
               true,
            );
            expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(false);
            await closeStore();

            const damaged = Buffer.alloc(16_384, 0x5a);
            fs.rmSync(path.join(directory, "publisher.db.wal"), {
               force: true,
            });
            fs.writeFileSync(path.join(directory, "publisher.db"), damaged);
            const second = await boot(undefined, env);
            expect(second.isInitialized).toBe(false);
            expect(second.initError).toContain("store.backend=postgres");
            expect(
               fs
                  .readFileSync(path.join(directory, "publisher.db"))
                  .equals(damaged),
            ).toBe(true);
            expect(fs.existsSync(path.join(directory, UNUSABLE_DIR))).toBe(
               false,
            );
         } finally {
            await closeStore();
            fs.rmSync(directory, { recursive: true, force: true });
            await admin.query(`DROP SCHEMA "${schema}" CASCADE`);
            await admin.end();
         }
      },
   );

   it("with recreate, opens a healthy store as is", async () => {
      await boot();
      await closeStore();

      const booted = await boot("recreate");

      expect(booted.isInitialized).toBe(true);
      expect(fs.existsSync(path.join(root, UNUSABLE_DIR))).toBe(false);
   });
});
