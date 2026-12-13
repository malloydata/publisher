// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import type { ResourceRepository } from "../DatabaseInterface";
import { RevisionConflictError } from "../revision";
import { DuckDBConnection } from "./DuckDBConnection";
import { createDuckDBRepository } from "./DuckDBRepository";
import { initializeSchema } from "./schema";

describe("revision (v1's ETag and If-Match)", () => {
   let dir: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;

   beforeEach(async () => {
      dir = await fs.mkdtemp(path.join(os.tmpdir(), "revision-"));
      db = new DuckDBConnection(path.join(dir, "publisher.db"));
      await db.initialize();
      await initializeSchema(db);
      repo = createDuckDBRepository(db);
   });

   afterEach(async () => {
      await db.close().catch(() => undefined);
      await fs.rm(dir, { recursive: true, force: true });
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
