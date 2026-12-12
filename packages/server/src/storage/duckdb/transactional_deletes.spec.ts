// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The storage layer's multi-row deletes against a real database. A prune of
 * connections or destinations removes all of its rows or none, and the rows
 * retrieval keys by a package or an environment go in the same commit as the
 * package's or environment's own rows, so a failure at any write leaves no
 * retrieval rows (stored warehouse values among them) without the row that
 * owns them.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { deletePackageEmbeddings } from "../../retrieval/index/purge";
import { failNthWrite } from "../../test_helpers/write_failure";
import { ConnectionRepository } from "./ConnectionRepository";
import { DuckDBConnection } from "./DuckDBConnection";
import { EnvironmentRepository } from "./EnvironmentRepository";
import { PackageRepository } from "./PackageRepository";
import { initializeSchema } from "./schema";
import { StorageDestinationRepository } from "./StorageDestinationRepository";
import { VersionRepository } from "./VersionRepository";

let dir: string;
let db: DuckDBConnection;
let environments: EnvironmentRepository;
let packages: PackageRepository;
let connections: ConnectionRepository;
let destinations: StorageDestinationRepository;
let versions: VersionRepository;

beforeEach(async () => {
   dir = await fs.mkdtemp(path.join(os.tmpdir(), "storage-tx-deletes-"));
   db = new DuckDBConnection(path.join(dir, "test.db"));
   await db.initialize();
   await initializeSchema(db);
   environments = new EnvironmentRepository(db);
   packages = new PackageRepository(db);
   connections = new ConnectionRepository(db);
   destinations = new StorageDestinationRepository(db);
   versions = new VersionRepository(db);
});
afterEach(async () => {
   await db.close();
   await fs.rm(dir, { recursive: true, force: true });
});

async function count(sql: string, params: unknown[] = []): Promise<number> {
   const [row] = await db.all<{ n: number }>(sql, params);
   return Number(row.n);
}

describe("pruning connection and destination rows", () => {
   it("a prune that fails at any row removes none of them", async () => {
      const env = await environments.createEnvironment({
         name: "env",
         path: "/tmp/env",
      });
      const ids: string[] = [];
      for (const name of ["a", "b", "c"]) {
         const row = await connections.createConnection({
            environmentId: env.id,
            name,
            type: "duckdb",
            config: {},
         });
         ids.push(row.id);
      }
      for (let nth = 1; nth <= ids.length; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(connections.deleteConnections(ids)).rejects.toThrow(
            `injected failure at write ${nth}`,
         );
         failing.restore();
         expect(await count("SELECT count(*) AS n FROM connections")).toBe(3);
      }
      await connections.deleteConnections(ids);
      expect(await count("SELECT count(*) AS n FROM connections")).toBe(0);
   });

   it("a destination prune that fails at any row removes none of them", async () => {
      const env = await environments.createEnvironment({
         name: "env",
         path: "/tmp/env",
      });
      const ids: string[] = [];
      for (const name of ["a", "b", "c"]) {
         const row = await destinations.upsert({
            environmentId: env.id,
            name,
            type: "ducklake",
            config: { name, type: "ducklake" },
         });
         ids.push(row.id);
      }
      for (let nth = 1; nth <= ids.length; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(destinations.deleteByIds(ids)).rejects.toThrow(
            `injected failure at write ${nth}`,
         );
         failing.restore();
         expect(
            await count("SELECT count(*) AS n FROM storage_destinations"),
         ).toBe(3);
      }
      await destinations.deleteByIds(ids);
      expect(
         await count("SELECT count(*) AS n FROM storage_destinations"),
      ).toBe(0);
   });
});

const WAREHOUSE_VALUES = "SELECT count(*) AS n FROM dimension_values";

async function seedRetrievalRows(
   environmentName: string,
   packageName: string,
): Promise<void> {
   await db.run(
      `INSERT INTO dimension_values (environment_name, package_name, dimension_key, value, normalized, count, origin, updated_at)
       VALUES (?, ?, 'k', 'a warehouse value', 'a warehouse value', 1, 'index', ?)`,
      [environmentName, packageName, new Date().toISOString()],
   );
}

describe("deleting a package's row and retrieval's rows for it", () => {
   async function seedPackage(): Promise<{ id: string; envId: string }> {
      const env =
         (await environments.getEnvironmentByName("env")) ??
         (await environments.createEnvironment({
            name: "env",
            path: "/tmp/env",
         }));
      const pkg = await packages.createPackage({
         environmentId: env.id,
         name: "pkg",
         manifestPath: "/tmp/env/pkg/publisher.json",
      });
      await seedRetrievalRows("env", "pkg");
      return { id: pkg.id, envId: env.id };
   }
   const purgeOf = (tx: Parameters<typeof deletePackageEmbeddings>[3]) =>
      deletePackageEmbeddings(db, "env", "pkg", tx);

   it("commits both together", async () => {
      const { id } = await seedPackage();
      await versions.deletePackage(id, (tx) => purgeOf(tx));
      expect(await packages.getPackageById(id)).toBeNull();
      expect(await count(WAREHOUSE_VALUES)).toBe(0);
   });

   it("a failure at any write, the package row's or the purge's, leaves both or neither: never retrieval rows with no package", async () => {
      const first = await seedPackage();
      const probe = failNthWrite(db, Number.MAX_SAFE_INTEGER);
      await versions.deletePackage(first.id, (tx) => purgeOf(tx));
      const writes = probe.statements();
      probe.restore();
      expect(writes).toBeGreaterThan(8);

      const { id } = await seedPackage();
      for (let nth = 1; nth <= writes; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(
            versions.deletePackage(id, (tx) => purgeOf(tx)),
         ).rejects.toThrow(`injected failure at write ${nth}`);
         failing.restore();
         // Rolled back whole: the package and its retrieval rows are both there.
         expect(await packages.getPackageById(id)).not.toBeNull();
         expect(await count(WAREHOUSE_VALUES)).toBe(1);
      }
   });

   it("a version removal's package delete takes the purge in its commit: a failure at any write leaves both or neither", async () => {
      const first = await seedPackage();
      const probe = failNthWrite(db, Number.MAX_SAFE_INTEGER);
      expect(
         await versions.deletePackageIfNoVersions(first.envId, "pkg", (tx) =>
            purgeOf(tx),
         ),
      ).toBe(true);
      const writes = probe.statements();
      probe.restore();
      expect(await count(WAREHOUSE_VALUES)).toBe(0);

      const { id, envId } = await seedPackage();
      for (let nth = 1; nth <= writes; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(
            versions.deletePackageIfNoVersions(envId, "pkg", (tx) =>
               purgeOf(tx),
            ),
         ).rejects.toThrow(`injected failure at write ${nth}`);
         failing.restore();
         expect(await packages.getPackageById(id)).not.toBeNull();
         expect(await count(WAREHOUSE_VALUES)).toBe(1);
      }
      await versions.deletePackageIfNoVersions(envId, "pkg", (tx) =>
         purgeOf(tx),
      );
      expect(await packages.getPackageById(id)).toBeNull();
      expect(await count(WAREHOUSE_VALUES)).toBe(0);
   });

   it("does not run the purge for a package with no row", async () => {
      let ran = false;
      const deleted = await versions.deletePackage("no-such-id", async () => {
         ran = true;
      });
      expect(deleted).toEqual([]);
      expect(ran).toBe(false);
   });
});

describe("deleting an environment's rows and retrieval's rows for it", () => {
   it("a failure in the purge leaves the environment's children, and a success removes both", async () => {
      const env = await environments.createEnvironment({
         name: "env",
         path: "/tmp/env",
      });
      await connections.createConnection({
         environmentId: env.id,
         name: "c",
         type: "duckdb",
         config: {},
      });
      await seedRetrievalRows("env", "pkg");
      await expect(
         environments.deleteEnvironmentCascade(env.id, async () => {
            throw new Error("purge failed");
         }),
      ).rejects.toThrow("purge failed");
      expect(await count("SELECT count(*) AS n FROM connections")).toBe(1);
      expect(await count(WAREHOUSE_VALUES)).toBe(1);

      await environments.deleteEnvironmentCascade(env.id, async (tx) => {
         await tx.run(
            "DELETE FROM dimension_values WHERE environment_name = ?",
            ["env"],
         );
      });
      expect(await count("SELECT count(*) AS n FROM connections")).toBe(0);
      expect(await count(WAREHOUSE_VALUES)).toBe(0);
      expect(await environments.getEnvironmentById(env.id)).toBeNull();
   });

   // Behaviour matrix row q2-delete-environment-cascade. DuckDB refuses to
   // delete the environment row in the transaction that deleted the rows that
   // reference it, so the cascade commits first and the row goes after it.
   async function seedEnvironment(): Promise<string> {
      const env = await environments.createEnvironment({
         name: "env",
         path: "/tmp/env",
      });
      await connections.createConnection({
         environmentId: env.id,
         name: "c",
         type: "duckdb",
         config: {},
      });
      await packages.createPackage({
         environmentId: env.id,
         name: "pkg",
         manifestPath: "/tmp/env/pkg/publisher.json",
      });
      return env.id;
   }
   const children = async (envId: string) => ({
      connections: await count(
         "SELECT count(*) AS n FROM connections WHERE environment_id = ?",
         [envId],
      ),
      packages: await count(
         "SELECT count(*) AS n FROM packages WHERE environment_id = ?",
         [envId],
      ),
   });

   /** How many writes a cascade issues; the last is the environment row's. */
   async function cascadeWrites(): Promise<number> {
      const envId = await seedEnvironment();
      const probe = failNthWrite(db, Number.MAX_SAFE_INTEGER);
      await environments.deleteEnvironmentCascade(envId);
      probe.restore();
      return probe.statements();
   }

   it("a failure at any write of the cascade leaves the environment and all of its rows", async () => {
      const writes = await cascadeWrites();
      // The cascade's deletes, then the environment row's own.
      expect(writes).toBeGreaterThanOrEqual(7);

      const envId = await seedEnvironment();
      for (let nth = 1; nth < writes; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(
            environments.deleteEnvironmentCascade(envId),
         ).rejects.toThrow(`injected failure at write ${nth}`);
         failing.restore();
         expect(await environments.getEnvironmentById(envId)).not.toBeNull();
         expect(await children(envId)).toEqual({ connections: 1, packages: 1 });
      }
   });

   it("a failure after the cascade commits leaves an empty environment, which deleting again removes", async () => {
      const last = await cascadeWrites();

      const envId = await seedEnvironment();
      const failing = failNthWrite(db, last);
      await expect(
         environments.deleteEnvironmentCascade(envId),
      ).rejects.toThrow(
         /injected failure at write \d+: DELETE FROM environments/,
      );
      failing.restore();
      expect(await environments.getEnvironmentById(envId)).not.toBeNull();
      expect(await children(envId)).toEqual({ connections: 0, packages: 0 });

      await environments.deleteEnvironmentCascade(envId);
      expect(await environments.getEnvironmentById(envId)).toBeNull();
   });
});
