// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

// Round-trip tests for the storage repositories against a REAL catalog (no
// mocks): DuckDB, or Postgres under PUBLISHER_TEST_CATALOG=postgres. The
// repositories were untested at the storage layer -- existing service specs
// mock the repository methods -- so these run their actual SQL. They guard
// the migration-sensitive behaviors: parameterized writes, JSON-column
// round-trips (config/metadata via JSON.stringify -> JSON.parse), TIMESTAMP ->
// Date mapping, and foreign-key relationships between the tables.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { EnvironmentRepository } from "./EnvironmentRepository";
import { PackageRepository } from "./PackageRepository";
import { VersionRepository } from "./VersionRepository";
import { ConnectionRepository } from "./ConnectionRepository";

describe("DuckDB storage repositories (real connection)", () => {
   let db: CatalogDriver;
   let closeCatalog: () => Promise<void>;
   let environments: EnvironmentRepository;
   let packages: PackageRepository;
   let connections: ConnectionRepository;

   beforeEach(async () => {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      ({ db, close: closeCatalog } = await openSpecCatalog());
      environments = new EnvironmentRepository(db);
      packages = new PackageRepository(db);
      connections = new ConnectionRepository(db);
   });

   afterEach(async () => {
      await closeCatalog().catch(() => undefined);
   });

   describe("EnvironmentRepository", () => {
      it("creates and reads back an environment, its row holding no wire-shaped JSON", async () => {
         const created = await environments.createEnvironment({
            name: "env-a",
            path: "/tmp/env-a",
            description: "first",
         });

         expect(created.id).toBeTruthy();
         expect(created.createdAt).toBeInstanceOf(Date);

         const byId = await environments.getEnvironmentById(created.id);
         expect(byId).not.toBeNull();
         expect(byId!.name).toBe("env-a");
         expect(byId!.description).toBe("first");
         // docs/publisher-v1.md, step 3: the row carries no API-shaped JSON.
         expect(
            await db.get("SELECT metadata FROM environments WHERE id = ?", [
               created.id,
            ]),
         ).toEqual({ metadata: null });
         // TIMESTAMP columns come back as Date
         expect(byId!.createdAt).toBeInstanceOf(Date);
         expect(byId!.updatedAt).toBeInstanceOf(Date);
      });

      it("looks up an environment by name", async () => {
         await environments.createEnvironment({
            name: "env-b",
            path: "/tmp/b",
         });
         const byName = await environments.getEnvironmentByName("env-b");
         expect(byName?.name).toBe("env-b");
         expect(await environments.getEnvironmentByName("nope")).toBeNull();
      });

      it("lists, updates, and deletes environments", async () => {
         const e = await environments.createEnvironment({
            name: "env-c",
            path: "/tmp/c",
         });

         expect(
            (await environments.listEnvironments()).map((x) => x.name),
         ).toContain("env-c");

         const updated = await environments.updateEnvironment(e.id, {
            description: "updated",
         });
         expect(updated.description).toBe("updated");

         await environments.deleteEnvironment(e.id);
         expect(await environments.getEnvironmentById(e.id)).toBeNull();
      });
   });

   describe("PackageRepository", () => {
      it("writes a package without the retired columns once a later release has dropped them (#2851)", async () => {
         // What 0.31.0 leaves behind; a rollback to this release must still
         // insert packages, by both of the paths that do.
         if (db.dialect === "duckdb") {
            // DuckDB drops no column of a table with a secondary index.
            await db.run("DROP INDEX idx_packages_environment_id");
         }
         await db.run("ALTER TABLE packages DROP COLUMN manifest_path");
         await db.run("ALTER TABLE packages DROP COLUMN metadata");
         if (db.dialect === "duckdb") {
            await db.run(
               "CREATE INDEX idx_packages_environment_id ON packages(environment_id)",
            );
         }
         const env = await environments.createEnvironment({
            name: "env-dropped",
            path: "/tmp/env-dropped",
         });
         await packages.createPackage({ environmentId: env.id, name: "a" });
         await packages.ensurePackage(env.id, "b");
         await new VersionRepository(db).commitPublish(
            {
               versionId: "1.0.0",
               environmentId: env.id,
               packageName: "c",
               dirName: "1.0.0",
               contentHash: "hash",
               sourceLocation: "/src/c",
               manifestPath: null,
               description: null,
            },
            () => true,
            { createPackage: true },
         );
         expect(
            (await packages.listPackages(env.id)).map((p) => p.name),
         ).toEqual(["a", "b", "c"]);
      });

      it("creates a package under an environment and reads it back", async () => {
         const env = await environments.createEnvironment({
            name: "env-pkg",
            path: "/tmp/env-pkg",
         });

         const pkg = await packages.createPackage({
            environmentId: env.id,
            name: "pkg-1",
         });

         const byId = await packages.getPackageById(pkg.id);
         expect(byId?.name).toBe("pkg-1");
         // Retired (RETIRED_COLUMNS, #2851): `''` and NULL while they exist.
         expect(
            await db.get(
               "SELECT manifest_path, metadata FROM packages WHERE id = ?",
               [pkg.id],
            ),
         ).toEqual({ manifest_path: "", metadata: null });

         const byName = await packages.getPackageByName(env.id, "pkg-1");
         expect(byName?.id).toBe(pkg.id);

         const list = await packages.listPackages(env.id);
         expect(list.map((p) => p.name)).toEqual(["pkg-1"]);

         await packages.deletePackage(pkg.id);
         expect(await packages.getPackageById(pkg.id)).toBeNull();
      });
   });

   describe("ConnectionRepository", () => {
      it("round-trips a connection's JSON config", async () => {
         const env = await environments.createEnvironment({
            name: "env-conn",
            path: "/tmp/env-conn",
         });

         const config = {
            account: "acct",
            warehouse: "wh",
            nested: { a: 1, b: ["x", "y"] },
         };
         const created = await connections.createConnection({
            environmentId: env.id,
            name: "snow",
            type: "snowflake",
            config,
         });

         const byId = await connections.getConnectionById(created.id);
         expect(byId).not.toBeNull();
         expect(byId!.type).toBe("snowflake");
         // Read back from its settings, with the row's name and type.
         expect(byId!.config).toEqual({
            name: "snow",
            type: "snowflake",
            ...config,
         });

         const byName = await connections.getConnectionByName(env.id, "snow");
         expect(byName?.id).toBe(created.id);
      });

      it("lists and deletes connections, including by environment", async () => {
         const env = await environments.createEnvironment({
            name: "env-conn2",
            path: "/tmp/env-conn2",
         });
         await connections.createConnection({
            environmentId: env.id,
            name: "c1",
            type: "postgres",
            config: { host: "h" },
         });
         await connections.createConnection({
            environmentId: env.id,
            name: "c2",
            type: "duckdb",
            config: {},
         });

         expect(
            (await connections.listConnections(env.id)).map((c) => c.name),
         ).toEqual(["c1", "c2"]);

         await connections.deleteConnectionsByEnvironmentId(env.id);
         expect(await connections.listConnections(env.id)).toEqual([]);
      });

      it("updates a connection's config", async () => {
         const env = await environments.createEnvironment({
            name: "env-conn3",
            path: "/tmp/env-conn3",
         });
         const c = await connections.createConnection({
            environmentId: env.id,
            name: "c",
            type: "postgres",
            config: { host: "old" },
         });

         const updated = await connections.updateConnection(c.id, {
            config: { host: "new", port: 5432 },
         });
         expect(updated.config).toEqual({
            name: "c",
            type: "postgres",
            host: "new",
            port: 5432,
         });

         const reread = await connections.getConnectionById(c.id);
         expect(reread!.config).toEqual(updated.config);
      });
   });
});
