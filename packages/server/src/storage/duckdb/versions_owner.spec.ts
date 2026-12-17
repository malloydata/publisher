// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/design/server-domain.md §1.4 (SD-H2): `versions.owner`, written beside
// `host_owned`, which the release before reads, for one minor.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import { forgetMigrationLedger } from "../../test_helpers/pre_ledger_store";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { createDuckDBRepository } from "./DuckDBRepository";
import { initializeSchema } from "./schema";

describe("a version's owner as a column", () => {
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

   const stored = async (versionId: string) =>
      db.get<{ owner: string | null; host_owned: boolean | null }>(
         "SELECT owner, host_owned FROM versions WHERE environment_id = ? AND package_name = 'p' AND version_id = ?",
         [envId, versionId],
      );

   const publish = (versionId: string, hostOwned = false) =>
      repo.commitPublish(
         {
            versionId,
            environmentId: envId,
            packageName: "p",
            dirName: versionId,
            contentHash: `h-${versionId}`,
            sourceLocation: null,
            manifestPath: hostOwned ? "/m.json" : null,
            description: null,
            hostOwned,
         },
         () => true,
         { createPackage: true },
      );

   it("is written on publish, beside host_owned", async () => {
      await publish("1.0.0");
      await publish("2.0.0", true);
      expect(await stored("1.0.0")).toEqual({
         owner: "standalone",
         host_owned: false,
      });
      expect(await stored("2.0.0")).toEqual({
         owner: "host:legacy",
         host_owned: true,
      });
      expect((await repo.getVersion(envId, "p", "2.0.0"))?.owner).toBe(
         "host:legacy",
      );
   });

   it("is host:legacy once a host adopts the version on v0, and keeps a host it already names", async () => {
      await publish("1.0.0");
      await repo.markVersionHostOwned(envId, "p", "1.0.0");
      expect(await stored("1.0.0")).toEqual({
         owner: "host:legacy",
         host_owned: true,
      });
      await db.run(
         "UPDATE versions SET owner = 'host:cp-1' WHERE version_id = '1.0.0'",
      );
      await repo.markVersionHostOwned(envId, "p", "1.0.0");
      expect((await stored("1.0.0"))?.owner).toBe("host:cp-1");
   });

   it("reads a row the release before wrote after a rollback (no owner) from host_owned, and fills it on the next manifest write", async () => {
      await publish("1.0.0");
      await publish("2.0.0");
      await db.run(
         "UPDATE versions SET owner = NULL, host_owned = TRUE WHERE version_id = '1.0.0'",
      );
      await db.run(
         "UPDATE versions SET owner = NULL, host_owned = FALSE WHERE version_id = '2.0.0'",
      );
      const host = await repo.getVersion(envId, "p", "1.0.0");
      expect(host?.owner).toBeNull();
      expect(host?.hostOwned).toBe(true);
      expect((await repo.getVersion(envId, "p", "2.0.0"))?.hostOwned).toBe(
         false,
      );
      await repo.setVersionManifestPath(envId, "p", "1.0.0", null);
      await repo.setVersionManifestPath(envId, "p", "2.0.0", null);
      expect((await stored("1.0.0"))?.owner).toBe("host:legacy");
      expect((await stored("2.0.0"))?.owner).toBe("standalone");
   });

   it("answers a host's when host_owned is set, whatever the owner says: v0 never clears the mark", async () => {
      await publish("1.0.0", true);
      await db.run(
         "UPDATE versions SET owner = 'standalone' WHERE version_id = '1.0.0'",
      );
      expect((await repo.getVersion(envId, "p", "1.0.0"))?.hostOwned).toBe(
         true,
      );
   });

   it("keeps a host's adopt made by the release before after a rollback, once rolled forward again", async () => {
      // Published standalone by this release.
      await publish("1.0.0");
      expect(await stored("1.0.0")).toEqual({
         owner: "standalone",
         host_owned: false,
      });
      // Rolled back: 0.26.x adopts it as it always did, setting host_owned
      // alone and leaving the owner it cannot see.
      await db.run(
         "UPDATE versions SET host_owned = TRUE, manifest_path = '/m.json' WHERE version_id = '1.0.0'",
      );
      // Rolled forward: the ledger records 0029, so no backfill runs again.
      await initializeSchema(db);
      const read = await repo.getVersion(envId, "p", "1.0.0");
      expect(read?.hostOwned).toBe(true);
      // The next manifest write makes the owner say so too.
      await repo.setVersionManifestPath(envId, "p", "1.0.0", null);
      expect(await stored("1.0.0")).toEqual({
         owner: "host:legacy",
         host_owned: true,
      });
   });

   it("backfills a store's existing versions from host_owned and their manifest", async () => {
      await publish("1.0.0");
      await publish("2.0.0", true);
      await publish("3.0.0", true);
      await db.run("UPDATE versions SET owner = NULL");
      // A row 0016's backfill never reached: host-owned by its manifest.
      await db.run(
         "UPDATE versions SET host_owned = NULL WHERE version_id = '3.0.0'",
      );
      await forgetMigrationLedger(db);
      await initializeSchema(db);
      expect((await stored("1.0.0"))?.owner).toBe("standalone");
      expect((await stored("2.0.0"))?.owner).toBe("host:legacy");
      expect((await stored("3.0.0"))?.owner).toBe("host:legacy");
   });
});
