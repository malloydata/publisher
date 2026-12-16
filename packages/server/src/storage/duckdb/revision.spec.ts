// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { ResourceRepository } from "../DatabaseInterface";
import { RevisionConflictError } from "../revision";
import { createDuckDBRepository } from "./DuckDBRepository";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";

describe("revision (v1's ETag and If-Match)", () => {
   let close: () => Promise<void>;
   let repo: ResourceRepository;

   beforeEach(async () => {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      const catalog = await openSpecCatalog();
      close = catalog.close;
      repo = createDuckDBRepository(catalog.db);
   });

   afterEach(async () => {
      await close().catch(() => undefined);
   });

   async function environment() {
      return repo.createEnvironment({ name: "env", path: "/tmp/env" });
   }

   it("starts each record at 1, and every update of it adds 1", async () => {
      const env = await environment();
      expect(env.revision).toBe(1);
      expect(
         (await repo.updateEnvironment(env.id, { description: "a" })).revision,
      ).toBe(2);

      const pkg = await repo.createPackage({
         environmentId: env.id,
         name: "p",
         manifestPath: "/tmp/p",
      });
      expect(pkg.revision).toBe(1);
      expect(
         (await repo.updatePackage(pkg.id, { description: "d" })).revision,
      ).toBe(2);

      const conn = await repo.createConnection({
         environmentId: env.id,
         name: "c",
         type: "postgres",
         config: { host: "a" },
      });
      expect(conn.revision).toBe(1);
      expect(
         (await repo.updateConnection(conn.id, { config: { host: "b" } }))
            .revision,
      ).toBe(2);

      const dest = await repo.upsertStorageDestination({
         environmentId: env.id,
         name: "s",
         type: "ducklake",
         config: { a: 1 },
      });
      expect(dest.revision).toBe(1);
      const again = await repo.upsertStorageDestination({
         environmentId: env.id,
         name: "s",
         type: "ducklake",
         config: { a: 2 },
      });
      expect(again.revision).toBe(2);

      const publish = (versionId: string) =>
         repo.commitPublish(
            {
               versionId,
               environmentId: env.id,
               packageName: "v",
               dirName: `v@${versionId}`,
               contentHash: versionId,
               sourceLocation: "/tmp/v",
               manifestPath: null,
               description: null,
            },
            () => true,
            { createPackage: true },
         );
      const first = await publish("1.0.0");
      expect(first.version.revision).toBe(1);
      await publish("1.1.0");
      // 1.1.0 became latest, which stamped 1.0.0's demoted_at: one update.
      const archived = await repo.setVersionArchived(
         env.id,
         "v",
         "1.0.0",
         true,
      );
      expect(archived.revision).toBe(3);
   });

   it("starts a run at 1 and adds 1 for each change of it, not for a lease renewal", async () => {
      const env = await environment();
      const run = await repo.createMaterialization(env.id, "pkg", "PENDING");
      expect(run.revision).toBe(1);
      const started = await repo.updateMaterialization(run.id, {
         status: "MANIFEST_ROWS_READY",
      });
      expect(started.revision).toBe(2);
      // A heartbeat, not a change of the run: its revision stays.
      await repo.renewMaterializationLease(run.id);
      expect((await repo.getMaterializationById(run.id))?.revision).toBe(2);
      const done = await repo.updateMaterializationFrom(
         run.id,
         { status: "FAILED", error: "x" },
         ["MANIFEST_ROWS_READY"],
      );
      expect(done?.revision).toBe(3);
   });

   it("writes an update that names the record's current revision, and refuses one that names an older one, writing nothing", async () => {
      const env = await environment();
      const updated = await repo.updateEnvironment(
         env.id,
         { description: "first" },
         { expectedRevision: 1 },
      );
      expect(updated.revision).toBe(2);
      await expect(
         repo.updateEnvironment(
            env.id,
            { description: "stale" },
            { expectedRevision: 1 },
         ),
      ).rejects.toBeInstanceOf(RevisionConflictError);
      const kept = await repo.getEnvironmentById(env.id);
      expect([kept?.description, kept?.revision]).toEqual(["first", 2]);

      const pkg = await repo.createPackage({
         environmentId: env.id,
         name: "p",
         manifestPath: "/tmp/p",
      });
      await expect(
         repo.updatePackage(
            pkg.id,
            { description: "x" },
            { expectedRevision: 7 },
         ),
      ).rejects.toBeInstanceOf(RevisionConflictError);
      expect((await repo.getPackageById(pkg.id))?.revision).toBe(1);

      const conn = await repo.createConnection({
         environmentId: env.id,
         name: "c",
         type: "postgres",
         config: { host: "a" },
      });
      await expect(
         repo.updateConnection(
            conn.id,
            { config: { host: "z" } },
            { expectedRevision: 2 },
         ),
      ).rejects.toBeInstanceOf(RevisionConflictError);
      const stored = await repo.getConnectionById(conn.id);
      expect([stored?.config, stored?.revision]).toEqual([{ host: "a" }, 1]);
   });
});
