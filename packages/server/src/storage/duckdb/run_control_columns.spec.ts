// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, step 3: a run's control fields promoted to columns.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import { forgetMigrationLedger } from "../../test_helpers/pre_ledger_store";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { createDuckDBRepository } from "./DuckDBRepository";
import { initializeSchema } from "./schema";

describe("a run's trigger, mode and scope as columns", () => {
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

   const columns = async (id: string) =>
      db.get<{
         trigger: string | null;
         mode: string | null;
         scope: string | null;
      }>("SELECT trigger, mode, scope FROM materializations WHERE id = ?", [
         id,
      ]);

   it("records them on create, beside the metadata the release before reads", async () => {
      const run = await repo.createMaterialization(envId, "p", "FAILED", {
         trigger: "scheduler",
         mode: "auto",
         scope: "version",
         versionId: "1.0.0",
      });
      expect(await columns(run.id)).toEqual({
         trigger: "scheduler",
         mode: "auto",
         scope: "version",
      });
      expect(run.metadata).toMatchObject({
         trigger: "scheduler",
         mode: "auto",
      });
   });

   it("still finds a run the release before wrote with its fields in metadata alone", async () => {
      const run = await repo.createMaterialization(envId, "p", "FAILED", {
         trigger: "scheduler",
      });
      await db.run(
         "UPDATE materializations SET trigger = NULL, mode = NULL, scope = NULL WHERE id = ?",
         [run.id],
      );
      expect(await repo.getLatestScheduledFireAt(envId, "p")).not.toBeNull();
   });

   it("backfills a store's existing runs from their metadata", async () => {
      const run = await repo.createMaterialization(envId, "p", "FAILED", {
         trigger: "on_demand",
         mode: "orchestrated",
         scope: "package",
      });
      await db.run(
         "UPDATE materializations SET trigger = NULL, mode = NULL, scope = NULL",
      );
      await forgetMigrationLedger(db);
      await initializeSchema(db);
      expect(await columns(run.id)).toEqual({
         trigger: "on_demand",
         mode: "orchestrated",
         scope: "package",
      });
   });
});
