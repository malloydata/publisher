// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What each booted admin listener may expire by id: a `serve` boot's shares a
 * process with serving, so it expires no extract generation's snapshot; a
 * `role: admin` boot's keeps only each live table's newest. The catalog is a
 * DuckLake on local files (test_helpers/extract_lake.ts).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import express from "express";
import { mkdtempSync, rmSync } from "node:fs";
import { Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import request from "supertest";
import { CatalogAdmin } from "../../../src/service/admin/catalog_admin";
import * as health from "../../../src/service/server_root/health";
import { Settings } from "../../../src/settings";
import { spyOnDuckDB } from "../../../src/test_helpers/duckdb_prototype_spy";
import {
   fileLake,
   type FileLake,
} from "../../../src/test_helpers/extract_lake";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { buildApp, type BuiltApp } from "../../../src/boot/main_server";

const root = mkdtempSync(join(tmpdir(), "admin-listener-"));
let lake: FileLake;
let settings: ReturnType<typeof installSettings>;
let app: BuiltApp;
/** A generation table's two tagged commits, the older first. */
const tagged: number[] = [];
const EXPIRATIONS = "/api/v0/catalogs/lake/snapshot-expirations";
const spies: { mockRestore(): void }[] = [];

beforeAll(async () => {
   lake = await fileLake();
   settings = installSettings({
      cwd: root,
      env: {
         PUBLISHER_ROOT: root,
         PUBLISHER_ADMIN_PORT: "4999",
         PUBLISHER_ADMIN_CATALOG_DATABASE:
            "host=127.0.0.1 port=1 dbname=none connect_timeout=1",
      },
      file: { environments: [] },
   });
   // The catalog database's part, which needs a Postgres.
   const internals = CatalogAdmin.prototype as unknown as {
      withCatalogDatabase(): Promise<unknown>;
      connection(): unknown;
   };
   spies.push(
      spyOn(internals, "withCatalogDatabase").mockImplementation(async () => ({
         owner: undefined,
         filesOlderThan: new Date(0),
      })),
      spyOn(internals, "connection").mockImplementation(() => lake.destination),
   );
   app = await buildApp(Settings.current());
   await app.environmentStore.finishedInitialization;
   const table = "lake.main.a__x0123456789abcdef__g1";
   for (const [i, sql] of [
      `CREATE TABLE ${table} AS SELECT 1 AS id`,
      `INSERT INTO ${table} VALUES (2)`,
   ].entries()) {
      tagged.push(await lake.commit("a__x0123456789abcdef", i + 1, sql));
   }
   await lake.query("CREATE TABLE lake.main.other AS SELECT 1 AS id");
});

afterAll(async () => {
   await app?.environmentStore.storageManager.close();
   for (const spy of spies) spy.mockRestore();
   settings.restore();
   lake.restore();
   rmSync(root, { recursive: true, force: true });
});

describe("a serve boot's admin listener", () => {
   it("keeps a tagged snapshot listed by id, one no live table needs included", async () => {
      const done = await request(app.admin!)
         .post(EXPIRATIONS)
         .send({ snapshotIds: tagged });

      expect([done.status, done.body.expired]).toEqual([200, []]);
      expect(done.body.kept).toEqual(
         tagged.map((snapshotId) => ({
            snapshotId,
            reason: "SERVING_LISTENER",
         })),
      );
      expect(done.body).not.toHaveProperty("fileCleanupError");
   });
});

describe("a `role: admin` boot's listener", () => {
   it("expires a listed tagged snapshot but a live table's newest, and answers 200 with `fileCleanupError` when the cleanup then fails", async () => {
      // The app boot/admin_server.ts builds, taken where it would listen.
      const built: express.Express[] = [];
      const listen = spyOn(express.application, "listen").mockImplementation(
         function (this: express.Express) {
            built.push(this);
            return new Server();
         } as never,
      );
      const signals = spyOn(
         health,
         "registerSignalHandlers",
      ).mockImplementation(() => {});
      try {
         await import("../../../src/boot/admin_server");
      } finally {
         listen.mockRestore();
         signals.mockRestore();
      }
      const run = DuckDBConnection.prototype.runSQL;
      const cleanup = spyOnDuckDB("runSQL").mockImplementation(async function (
         this: DuckDBConnection,
         ...args: Parameters<typeof run>
      ) {
         if (args[0].includes("ducklake_cleanup_old_files")) {
            throw new Error("password=hunter2");
         }
         return run.apply(this, args);
      });
      try {
         const done = await request(built[0])
            .post(EXPIRATIONS)
            .send({ snapshotIds: tagged });

         expect([done.status, done.body]).toEqual([
            200,
            {
               snapshotsExpired: 1,
               expired: [tagged[0]],
               kept: [{ snapshotId: tagged[1], reason: "EXTRACT_GENERATION" }],
               notFound: [],
               filesDeleted: 0,
               fileCleanupError: {
                  reason: "FILE_CLEANUP_FAILED",
                  message:
                     "The snapshots were expired, but deleting retired files failed (Error). A later expiry deletes them.",
               },
            },
         ]);
      } finally {
         cleanup.mockRestore();
      }
   });
});
