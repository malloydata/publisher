// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `versions.files` (migration 0031): a published version's file manifest,
// written at publish, filled once for a version that has none, never
// replaced.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { createDuckDBRepository } from "./DuckDBRepository";

describe("a version's file manifest as a column", () => {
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

   const publish = (versionId: string, fileManifest?: string) =>
      repo.commitPublish(
         {
            versionId,
            environmentId: envId,
            packageName: "p",
            dirName: versionId,
            contentHash: `h-${versionId}`,
            sourceLocation: null,
            manifestPath: null,
            description: null,
            ...(fileManifest !== undefined ? { fileManifest } : {}),
         },
         () => true,
         { createPackage: true },
      );

   const read = async (versionId: string) =>
      (await repo.getVersion(envId, "p", versionId))?.fileManifest;

   it("is written on publish, and null when none is given", async () => {
      await publish("1.0.0", '{"format":1}');
      await publish("2.0.0");
      expect(await read("1.0.0")).toBe('{"format":1}');
      expect(await read("2.0.0")).toBeNull();
   });

   it("is filled once for a version that has none, never replaced", async () => {
      await publish("1.0.0");
      await repo.setVersionFiles(envId, "p", "1.0.0", "first");
      await repo.setVersionFiles(envId, "p", "1.0.0", "second");
      expect(await read("1.0.0")).toBe("first");
      await publish("2.0.0", "kept");
      await repo.setVersionFiles(envId, "p", "2.0.0", "other");
      expect(await read("2.0.0")).toBe("kept");
   });
});
