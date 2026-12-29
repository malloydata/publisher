// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/design/server-domain.md §1.4 (SD-H2): `versions.owner`, the one record
// of who controls a version. `host_owned`, the older mark, is neither read nor
// written (#2852; owner_and_run_columns.spec.ts), and a later release drops it.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import { forgetMigrationLedger } from "../../test_helpers/pre_ledger_store";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { migrate } from "../migrations/runner";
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

   it("is written on publish, and host_owned is not", async () => {
      await publish("1.0.0");
      await publish("2.0.0", true);
      expect(await stored("1.0.0")).toEqual({
         owner: "standalone",
         host_owned: null,
      });
      expect(await stored("2.0.0")).toEqual({
         owner: "host:legacy",
         host_owned: null,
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
         host_owned: null,
      });
      await db.run(
         "UPDATE versions SET owner = 'host:cp-1' WHERE version_id = '1.0.0'",
      );
      await repo.markVersionHostOwned(envId, "p", "1.0.0");
      expect((await stored("1.0.0"))?.owner).toBe("host:cp-1");
   });

   it("adopts a version once: a second mark moves no revision", async () => {
      await publish("1.0.0");
      await repo.markVersionHostOwned(envId, "p", "1.0.0");
      const adopted = await repo.getVersion(envId, "p", "1.0.0");
      await repo.markVersionHostOwned(envId, "p", "1.0.0");
      expect((await repo.getVersion(envId, "p", "1.0.0"))?.revision).toBe(
         adopted!.revision,
      );
   });

   it("is published, bound, adopted and given a manifest in a store whose host_owned a later release dropped", async () => {
      // What a rollback from 0.32.0 to this release opens.
      if (db.dialect === "duckdb") {
         // DuckDB drops no column of a table with a secondary index.
         await db.run("DROP INDEX idx_versions_environment_package");
         await db.run("DROP INDEX idx_versions_package_seq");
      }
      await db.run("ALTER TABLE versions DROP COLUMN host_owned");
      if (db.dialect === "duckdb") {
         await db.run(
            "CREATE INDEX idx_versions_environment_package ON versions(environment_id, package_name)",
         );
         await db.run(
            "CREATE UNIQUE INDEX idx_versions_package_seq ON versions (environment_id, package_name, seq)",
         );
      }
      // The check of the store's shape accepts it, and applies nothing.
      expect((await migrate(db)).applied).toEqual([]);

      await publish("1.0.0");
      await publish("2.0.0");
      await publish("3.0.0", true);
      await repo.markVersionHostOwned(envId, "p", "1.0.0");
      await repo.setVersionManifestPath(envId, "p", "1.0.0", "/m2.json");
      const bound = await repo.bindVersion(envId, "p", "2.0.0", "h-2.0.0", {
         manifestPath: "/m3.json",
         hostOwned: true,
      });
      expect(bound?.version.owner).toBe("host:legacy");
      for (const v of ["1.0.0", "2.0.0", "3.0.0"]) {
         const version = await repo.getVersion(envId, "p", v);
         expect([v, version?.owner, version?.hostOwned]).toEqual([
            v,
            "host:legacy",
            true,
         ]);
      }
   });

   it("backfills a store's existing versions from host_owned and their manifest", async () => {
      await publish("1.0.0");
      await publish("2.0.0");
      await publish("3.0.0", true);
      // As a release before 0029 left them. The third is a row 0016's
      // backfill never reached: host-owned by its manifest.
      await db.run("UPDATE versions SET owner = NULL, host_owned = NULL");
      await db.run(
         "UPDATE versions SET host_owned = (version_id = '2.0.0') WHERE version_id <> '3.0.0'",
      );
      await forgetMigrationLedger(db);
      await initializeSchema(db);
      expect((await stored("1.0.0"))?.owner).toBe("standalone");
      expect((await stored("2.0.0"))?.owner).toBe("host:legacy");
      expect((await stored("3.0.0"))?.owner).toBe("host:legacy");
   });
});
