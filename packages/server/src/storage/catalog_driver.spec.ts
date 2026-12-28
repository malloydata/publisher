// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   StoreTransactionAbortedError,
   type CatalogDriver,
} from "./catalog_driver";
import { DuckDBConnection } from "./duckdb/DuckDBConnection";

// The catalog's repositories, the migration runner and the migration type,
// which a second backend has to serve unchanged.
const THROUGH_THE_DRIVER = [
   "DatabaseInterface.ts",
   "duckdb/ConnectionRepository.ts",
   "duckdb/DuckDBRepository.ts",
   "duckdb/EnvironmentRepository.ts",
   "duckdb/InputObservationRepository.ts",
   "duckdb/MaterializationRepository.ts",
   "duckdb/PackageRepository.ts",
   "duckdb/StorageDestinationRepository.ts",
   "duckdb/VersionContractRepository.ts",
   "duckdb/VersionRepository.ts",
   "duckdb/rows.ts",
   "migrations/introspect.ts",
   "migrations/migration.ts",
   "migrations/runner.ts",
];

describe("the catalog driver", () => {
   it("is the only way the repositories and the migration runner reach the database", () => {
      // schema.ts and schema_shape.ts are the embedded store's own schema
      // setup and check.
      for (const file of THROUGH_THE_DRIVER) {
         const text = fs.readFileSync(path.join(import.meta.dir, file), "utf8");
         expect(`${file}: ${text}`).not.toMatch(
            /from "(\.\.?\/)+(duckdb\/)?DuckDBConnection"/,
         );
      }
   });

   describe("on the embedded DuckDB store", () => {
      let db: DuckDBConnection | undefined;
      afterEach(async () => {
         await db?.close();
         db = undefined;
      });

      it("tells a duplicate primary key from any other failure", async () => {
         db = new DuckDBConnection(":memory:");
         await db.initialize();
         const driver: CatalogDriver = db;
         await driver.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
         await driver.run("INSERT INTO t VALUES (1)");
         const duplicate = await driver
            .run("INSERT INTO t VALUES (1)")
            .catch((e: unknown) => e);
         const missing = await driver
            .run("INSERT INTO no_such_table VALUES (1)")
            .catch((e: unknown) => e);
         expect(driver.isUniqueViolation(duplicate)).toBe(true);
         expect(driver.isUniqueViolation(missing)).toBe(false);
      });

      it("tells a duplicate on one key column from one on another, and a NOT NULL failure from either", async () => {
         db = new DuckDBConnection(":memory:");
         await db.initialize();
         const driver: CatalogDriver = db;
         await driver.run(
            "CREATE TABLE slots (id INTEGER PRIMARY KEY, active_key VARCHAR UNIQUE, note VARCHAR NOT NULL)",
         );
         await driver.run("INSERT INTO slots VALUES (1, 'a', 'x')");
         const onSlot = await driver
            .run("INSERT INTO slots VALUES (2, 'a', 'x')")
            .catch((e: unknown) => e);
         const onId = await driver
            .run("INSERT INTO slots VALUES (1, 'b', 'x')")
            .catch((e: unknown) => e);
         const notNull = await driver
            .run("INSERT INTO slots VALUES (3, 'c', NULL)")
            .catch((e: unknown) => e);
         expect(driver.isUniqueViolation(onSlot, "active_key")).toBe(true);
         expect(driver.isUniqueViolation(onId, "active_key")).toBe(false);
         expect(driver.isUniqueViolation(onId)).toBe(true);
         expect(driver.isUniqueViolation(notNull)).toBe(false);
      });

      it("commits a transaction's statements together, or none of them", async () => {
         db = new DuckDBConnection(":memory:");
         await db.initialize();
         const driver: CatalogDriver = db;
         await driver.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
         await driver
            .transaction(async (tx) => {
               await tx.run("INSERT INTO t VALUES (1)");
               await tx.run("INSERT INTO t VALUES (1)");
            })
            .catch(() => undefined);
         expect(await driver.all("SELECT id FROM t")).toEqual([]);
         await driver.transaction(async (tx) => {
            await tx.run("INSERT INTO t VALUES (1)");
            await tx.run("INSERT INTO t VALUES (2)");
         });
         expect(
            (
               await driver.all<{ id: number }>("SELECT id FROM t ORDER BY id")
            ).map((r) => r.id),
         ).toEqual([1, 2]);
      });

      it("fails a transaction whose failed statement was swallowed, and keeps nothing of it", async () => {
         db = new DuckDBConnection(":memory:");
         await db.initialize();
         const driver: CatalogDriver = db;
         await driver.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
         let swallowed: unknown;
         const outcome = await driver
            .transaction(async (tx) => {
               await tx.run("INSERT INTO t VALUES (1)");
               await tx.run("INSERT INTO t VALUES (1)").catch((e: unknown) => {
                  swallowed = e;
               });
            })
            .catch((e: unknown) => e);
         expect(outcome).toBeInstanceOf(StoreTransactionAbortedError);
         expect((outcome as Error).cause).toBe(swallowed);
         expect(await driver.all("SELECT id FROM t")).toEqual([]);
         // The driver's next transaction is not left inside the aborted one.
         await driver.transaction((tx) => tx.run("INSERT INTO t VALUES (2)"));
         expect(await driver.all<{ id: number }>("SELECT id FROM t")).toEqual([
            { id: 2 },
         ]);
      });
   });
});
