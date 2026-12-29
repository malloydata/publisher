// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// #2852, the expand half (0.29.0): a version's owner is read from
// `versions.owner` alone, and a run's trigger, mode and scope from their
// columns. The metadata copies are still written. `host_owned` is not, since
// 0.31.x: every release from 0.29.0 reads the owner alone. Migration
// `owner_and_run_columns` settles
// the rows a release before those columns wrote after a rollback.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import { MIGRATIONS } from "../migrations";
import { migrationLabel } from "../migrations/migration";
import { LEDGER_TABLE, migrate, readLedger } from "../migrations/runner";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { createDuckDBRepository } from "./DuckDBRepository";

// Found by name, not number: the number settles when the PR merges into the
// release branch (scripts/release/renumber-migrations.mjs).
const byName = (name: string) => {
   const found = MIGRATIONS.find((m) => m.name === name);
   if (!found) throw new Error(`no migration named ${name}`);
   return found;
};
const THIS = byName("owner_and_run_columns");
/** 0.28.x's last migration. */
const LAST_OF_RELEASE_BEFORE = byName("empty_retired_tables");
/** The migrations 0.28.x knows. */
const RELEASE_BEFORE = MIGRATIONS.filter(
   (m) => m.id <= LAST_OF_RELEASE_BEFORE.id,
);

describe("#2852: owner and the run control columns, read alone", () => {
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

   /** As a store 0.28.x left: this migration not yet applied. */
   const asReleaseBefore = () =>
      db.run(`DELETE FROM ${LEDGER_TABLE} WHERE version = ${THIS.id}`);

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

   const runColumns = async (id: string) =>
      db.get<{
         trigger: string | null;
         mode: string | null;
         scope: string | null;
      }>("SELECT trigger, mode, scope FROM materializations WHERE id = ?", [
         id,
      ]);

   describe("upgrading a 0.28.x store (owner_and_run_columns)", () => {
      it("gives every version an owner as 0.28.x read it, host_owned's mark included", async () => {
         await publish("1.0.0");
         await publish("2.0.0");
         await publish("3.0.0", true);
         await publish("4.0.0");
         await publish("5.0.0", true);
         await asReleaseBefore();
         // 0.26.x, rolled back to, adopted by host_owned alone.
         await db.run(
            "UPDATE versions SET host_owned = TRUE WHERE version_id = '1.0.0'",
         );
         // Rows a release before 0029 wrote: no owner.
         await db.run(
            "UPDATE versions SET owner = NULL WHERE version_id IN ('2.0.0', '3.0.0')",
         );
         // No owner and no mark (before 0016's backfill), with a manifest.
         await db.run(
            "UPDATE versions SET owner = NULL, host_owned = NULL, manifest_path = '/m.json' WHERE version_id = '4.0.0'",
         );
         // A host it already names is kept.
         await db.run(
            "UPDATE versions SET owner = 'host:cp-1' WHERE version_id = '5.0.0'",
         );

         expect(await migrate(db)).toMatchObject({
            applied: [migrationLabel(THIS)],
         });

         expect((await stored("1.0.0"))?.owner).toBe("host:legacy");
         expect((await stored("2.0.0"))?.owner).toBe("standalone");
         expect((await stored("3.0.0"))?.owner).toBe("host:legacy");
         expect((await stored("4.0.0"))?.owner).toBe("host:legacy");
         expect((await stored("5.0.0"))?.owner).toBe("host:cp-1");
         for (const [v, host] of [
            ["1.0.0", true],
            ["2.0.0", false],
            ["3.0.0", true],
            ["4.0.0", true],
            ["5.0.0", true],
         ] as const) {
            expect([
               v,
               (await repo.getVersion(envId, "p", v))?.hostOwned,
            ]).toEqual([v, host]);
         }
      });

      it("fills a run's control columns from its metadata, and leaves a set column alone", async () => {
         const old = await repo.createMaterialization(envId, "p", "FAILED", {
            trigger: "scheduler",
            mode: "orchestrated",
            scope: "version",
         });
         const partly = await repo.createMaterialization(envId, "p", "FAILED", {
            trigger: "on_demand",
            mode: "auto",
         });
         await asReleaseBefore();
         // A release before 0.26.2 wrote the first with no columns.
         await db.run(
            "UPDATE materializations SET trigger = NULL, mode = NULL, scope = NULL WHERE id = ?",
            [old.id],
         );
         await db.run(
            "UPDATE materializations SET trigger = NULL, mode = 'orchestrated' WHERE id = ?",
            [partly.id],
         );
         await migrate(db);
         expect(await runColumns(old.id)).toEqual({
            trigger: "scheduler",
            mode: "orchestrated",
            scope: "version",
         });
         expect(await runColumns(partly.id)).toEqual({
            trigger: "on_demand",
            mode: "orchestrated",
            scope: null,
         });
      });

      it("leaves a store 0.28.x still opens: the migration is compatible with the release before", async () => {
         await migrate(db);
         const ledger = await readLedger(db);
         expect(ledger.find((r) => r.version === THIS.id)).toMatchObject({
            compatible_with_prior: true,
         });
         // 0.28.x opens it as it is, and applies nothing.
         expect((await migrate(db, RELEASE_BEFORE)).applied).toEqual([]);
      });
   });

   describe("versions: read from the owner, host_owned left alone", () => {
      it("reads the owner, not host_owned", async () => {
         await publish("1.0.0");
         await publish("2.0.0", true);
         // A mark the owner does not say is no longer read.
         await db.run(
            "UPDATE versions SET host_owned = TRUE WHERE version_id = '1.0.0'",
         );
         await db.run(
            "UPDATE versions SET host_owned = FALSE WHERE version_id = '2.0.0'",
         );
         expect((await repo.getVersion(envId, "p", "1.0.0"))?.hostOwned).toBe(
            false,
         );
         expect((await repo.getVersion(envId, "p", "2.0.0"))?.hostOwned).toBe(
            true,
         );
      });

      it("leaves the mark an earlier release wrote as it is, on every write", async () => {
         await publish("1.0.0");
         await db.run(
            "UPDATE versions SET host_owned = FALSE WHERE version_id = '1.0.0'",
         );
         await repo.setVersionManifestPath(envId, "p", "1.0.0", "/m.json");
         // A manifest write leaves the owner; only a bind that bound adopts.
         expect(await stored("1.0.0")).toEqual({
            owner: "standalone",
            host_owned: false,
         });
         await repo.markVersionHostOwned(envId, "p", "1.0.0");
         expect(await stored("1.0.0")).toEqual({
            owner: "host:legacy",
            host_owned: false,
         });
      });

      it("writes no mark on a bind or a manifest write", async () => {
         await publish("1.0.0");
         const bind = (hostOwned: boolean) =>
            repo.bindVersion(envId, "p", "1.0.0", "h-1.0.0", {
               manifestPath: "/m.json",
               hostOwned,
            });
         await bind(false);
         expect(await stored("1.0.0")).toEqual({
            owner: "standalone",
            host_owned: null,
         });
         await bind(true);
         await repo.setVersionManifestPath(envId, "p", "1.0.0", null);
         expect(await stored("1.0.0")).toEqual({
            owner: "host:legacy",
            host_owned: null,
         });
      });
   });

   describe("runs: read from the columns, metadata still written", () => {
      it("reads trigger, mode and scope from their columns", async () => {
         const run = await repo.createMaterialization(envId, "p", "FAILED", {
            trigger: "on_demand",
            mode: "auto",
            scope: "package",
         });
         await db.run(
            "UPDATE materializations SET trigger = 'scheduler', mode = 'orchestrated', scope = 'version' WHERE id = ?",
            [run.id],
         );
         const read = await repo.getMaterializationById(run.id);
         expect(read).toMatchObject({
            trigger: "scheduler",
            mode: "orchestrated",
            scope: "version",
         });
         // The metadata copy is what it was: still there, no longer read.
         expect(read?.metadata).toMatchObject({
            trigger: "on_demand",
            mode: "auto",
            scope: "package",
         });
      });

      it("writes the metadata copies 0.28.x reads beside the columns", async () => {
         const run = await repo.createMaterialization(envId, "p", "FAILED", {
            trigger: "scheduler",
            mode: "auto",
            scope: "version",
            versionId: "1.0.0",
         });
         const row = await db.get<{ metadata: unknown }>(
            "SELECT metadata FROM materializations WHERE id = ?",
            [run.id],
         );
         const metadata =
            typeof row?.metadata === "string"
               ? JSON.parse(row.metadata)
               : row?.metadata;
         expect(metadata).toMatchObject({
            trigger: "scheduler",
            mode: "auto",
            scope: "version",
            versionId: "1.0.0",
         });
         expect(await runColumns(run.id)).toEqual({
            trigger: "scheduler",
            mode: "auto",
            scope: "version",
         });
      });

      it("finds the newest scheduled fire by the trigger column alone", async () => {
         const run = await repo.createMaterialization(envId, "p", "FAILED", {
            trigger: "scheduler",
         });
         await db.run(
            "UPDATE materializations SET trigger = NULL WHERE id = ?",
            [run.id],
         );
         expect(await repo.getLatestScheduledFireAt(envId, "p")).toBeNull();
      });
   });
});
