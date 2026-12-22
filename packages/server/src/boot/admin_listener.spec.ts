// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a `serve` boot's admin listener may expire: it shares a process with
 * serving, so it never expires an extract generation's snapshot by id. The
 * catalog is a DuckLake on local files (test_helpers/extract_lake.ts).
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import request from "supertest";
import { CatalogAdmin } from "../service/admin/catalog_admin";
import { tagCommitSql } from "../service/materialization/domain/extract_snapshots";
import { Settings } from "../settings";
import { fileLake, type FileLake } from "../test_helpers/extract_lake";
import { installSettings } from "../test_helpers/settings_env";
import { buildApp, type BuiltApp } from "./main_server";

const root = mkdtempSync(join(tmpdir(), "admin-listener-"));
let lake: FileLake;
let settings: ReturnType<typeof installSettings>;
let app: BuiltApp;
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
      const table = "lake.main.a__x0123456789abcdef__g1";
      const tagged: number[] = [];
      for (const [i, sql] of [
         `CREATE TABLE ${table} AS SELECT 1 AS id`,
         `INSERT INTO ${table} VALUES (2)`,
      ].entries()) {
         const [row] = await lake.query(
            "BEGIN TRANSACTION",
            sql,
            tagCommitSql("lake", "a__x0123456789abcdef", i + 1),
            "COMMIT",
            "SELECT max(snapshot_id)::BIGINT AS s FROM ducklake_snapshots('lake')",
         );
         tagged.push(Number(row.s));
      }
      await lake.query("CREATE TABLE lake.main.other AS SELECT 1 AS id");

      const done = await request(app.admin!)
         .post("/api/v0/catalogs/lake/snapshot-expirations")
         .send({ snapshotIds: tagged });

      expect([done.status, done.body.expired]).toEqual([200, []]);
      expect(done.body.kept).toEqual(
         tagged.map((snapshotId) => ({
            snapshotId,
            reason: "EXTRACT_GENERATION",
         })),
      );
   });
});
