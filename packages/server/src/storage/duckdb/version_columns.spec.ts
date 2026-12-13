// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, step 3: "The version columns v1 needs over today's
// storage: `seq`, `origin`, `parent_version`, `pinned`."

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import { forgetMigrationLedger } from "../../test_helpers/pre_ledger_store";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { createDuckDBRepository } from "./DuckDBRepository";
import { initializeSchema } from "./schema";

describe("a version's seq, origin, parent and pin", () => {
   let close: () => Promise<void>;
   let db: CatalogDriver;
   let repo: ResourceRepository;
   let envId: string;

   beforeEach(async () => {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      const catalog = await openSpecCatalog();
      close = catalog.close;
      db = catalog.db;
      repo = createDuckDBRepository(db);
      envId = (await repo.createEnvironment({ name: "env", path: "/tmp/env" }))
         .id;
   });

   afterEach(async () => {
      await close().catch(() => undefined);
   });

   const publish = (packageName: string, versionId: string) =>
      repo.commitPublish(
         {
            versionId,
            environmentId: envId,
            packageName,
            dirName: versionId,
            contentHash: versionId,
            sourceLocation: "/tmp/src",
            manifestPath: null,
            description: null,
         },
         () => true,
         { createPackage: true },
      );

   it("numbers each package's publishes from 1, in order, as publishes, unpinned and with no parent", async () => {
      const a1 = (await publish("a", "1.0.0")).version;
      const a2 = (await publish("a", "2.0.0")).version;
      const b1 = (await publish("b", "1.0.0")).version;
      expect([a1.seq, a2.seq, b1.seq]).toEqual([1, 2, 1]);
      for (const v of [a1, a2, b1]) {
         expect([v.origin, v.parentVersion, v.pinned]).toEqual([
            "publish",
            null,
            false,
         ]);
      }
      const listed = await repo.listVersions(envId, "a");
      expect(listed.map((v) => [v.versionId, v.seq])).toEqual(
         expect.arrayContaining([
            ["1.0.0", 1],
            ["2.0.0", 2],
         ]),
      );
   });

   it("takes the package's highest seq plus one (docs/publisher-v1.md, Publish), whatever was deleted below it", async () => {
      await publish("a", "1.0.0");
      await publish("a", "2.0.0");
      await publish("a", "3.0.0");
      await repo.deleteVersion(envId, "a", "2.0.0");
      expect((await publish("a", "4.0.0")).version.seq).toBe(4);
   });

   it("backfills a store's existing versions in the order they were made, as publishes", async () => {
      await publish("a", "2.0.0");
      await publish("a", "1.0.0");
      // Made a minute apart, so the order does not rest on the clock's
      // resolution; then as a release before the columns left the rows.
      await db.run(
         "UPDATE versions SET created_at = ? WHERE version_id = '2.0.0'",
         ["2026-01-01T00:00:00.000Z"],
      );
      await db.run(
         "UPDATE versions SET created_at = ? WHERE version_id = '1.0.0'",
         ["2026-01-01T00:01:00.000Z"],
      );
      await db.run(
         "UPDATE versions SET seq = NULL, origin = NULL, pinned = NULL",
      );
      await forgetMigrationLedger(db);
      await initializeSchema(db);
      const listed = await repo.listVersions(envId, "a");
      expect(
         listed
            .map((v) => [v.versionId, v.seq, v.origin, v.pinned])
            .sort((x, y) => Number(x[1]) - Number(y[1])),
      ).toEqual([
         ["2.0.0", 1, "publish", false],
         ["1.0.0", 2, "publish", false],
      ]);
   });
});
