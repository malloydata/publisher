// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The DuckDB 2.0 instance options Publisher sets on every instance it opens:
 * the async I/O thread cap and the storage format pin. A canary for each, so
 * an engine upgrade that changes what they bound fails here.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DUCKDB_STORAGE_COMPATIBILITY_VERSION } from "../../config";
import { DuckDBConnection as StoreConnection } from "../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../test_helpers/settings_env";
import { threadCount } from "../../test_helpers/thread_count";
import {
   installDuckDBInstanceSharing,
   withStorageCompatibility,
   withThreadCap,
} from "./duckdb_instance_sharing";

installDuckDBInstanceSharing();

/**
 * The storage version a DuckDB file's main header records: a little-endian
 * uint64 after the `DUCK` magic at byte 8.
 */
function storageVersionOf(file: string): number {
   const header = Buffer.alloc(20);
   const fd = fs.openSync(file, "r");
   try {
      fs.readSync(fd, header, 0, 20, 0);
   } finally {
      fs.closeSync(fd);
   }
   expect(header.subarray(8, 12).toString("latin1")).toBe("DUCK");
   return Number(header.readBigUInt64LE(12));
}

/**
 * {@link storageVersionOf} of a file whose connection has closed. DuckDB lets go
 * of it only once the connection's handles are garbage-collected, and until then
 * Windows refuses to open it (`EBUSY`).
 */
async function releasedStorageVersionOf(file: string): Promise<number> {
   const deadline = Date.now() + 4_000;
   for (;;) {
      try {
         return storageVersionOf(file);
      } catch (error) {
         const { code } = error as NodeJS.ErrnoException;
         if (code !== "EBUSY" || Date.now() >= deadline) throw error;
      }
      Bun.gc(true);
      await Bun.sleep(50);
   }
}

/**
 * The storage versions DuckDB 1.5 (a Publisher release before DuckDB 2.0) opens. Measured: 1.5.5
 * refuses a 2.0 `latest` file with "Trying to read a database file with
 * version number 999, but we can only read versions between 64 and 68", and
 * opens a file 2.0 wrote under `v1.5.0` (68).
 */
const READABLE_BY_1_5 = { min: 64, max: 68 };

let dir: string;
beforeEach(() => {
   dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "duck-opts-")));
});
afterEach(() => {
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("DuckDB async I/O threads", () => {
   it.skipIf(threadCount() === undefined)(
      "start no more threads per instance than the thread cap allows, where DuckDB 2.0's default starts four per CPU",
      async () => {
         const { restore } = installSettings({
            env: { PUBLISHER_DUCKDB_THREADS: "2" },
         });
         const options = withStorageCompatibility(withThreadCap({}));
         restore();
         expect(options).toMatchObject({ threads: "2", async_threads: "2" });
         const parquet = path.join(dir, "t.parquet");
         const held: { instance: DuckDBInstance; close(): void }[] = [];
         Bun.gc(true);
         const before = threadCount()!;
         const instances = 5;
         try {
            for (let i = 0; i < instances; i++) {
               const instance = await DuckDBInstance.create(
                  ":memory:",
                  options,
               );
               const connection = await instance.connect();
               held.push({
                  instance,
                  close: () => {
                     connection.disconnectSync();
                     instance.closeSync();
                  },
               });
               // Parallel enough to start every worker, and file I/O for the async pool.
               await connection.run(
                  "SELECT count(*) FROM range(2000000) t(x) WHERE x % 7 = 0",
               );
               await connection.run(
                  `COPY (SELECT range AS x FROM range(100000)) TO '${parquet}'`,
               );
               await connection.run(`SELECT count(*) FROM '${parquet}'`);
            }
            const perInstance = (threadCount()! - before) / instances;
            // Measured on 2.0.1: about 3 per instance capped, about 73 at DuckDB's default on 18 cores.
            expect(
               perInstance,
               "An instance started more threads than threads + async_threads: check DuckDB's thread options after an engine upgrade",
            ).toBeLessThanOrEqual(2 * 2 + 4);
         } finally {
            for (const { close } of held) close();
         }
      },
   );
});

describe("DuckDB storage compatibility pin", () => {
   it("pins v1.5.0, which DuckDB 1.5 reads", () => {
      expect(DUCKDB_STORAGE_COMPATIBILITY_VERSION).toBe("v1.5.0");
      expect(withStorageCompatibility({})).toEqual({
         storage_compatibility_version: "v1.5.0",
      });
      expect(
         withStorageCompatibility({ storage_compatibility_version: "latest" }),
      ).toEqual({ storage_compatibility_version: "latest" });
   });

   it("writes publisher.db in a storage version a DuckDB 1.5 rollback opens", async () => {
      const file = path.join(dir, "publisher.db");
      const store = new StoreConnection(file);
      await store.initialize();
      await store.run(
         "CREATE TABLE kept AS SELECT range AS id FROM range(100)",
      );
      await store.run("CHECKPOINT");
      await store.close();
      const version = storageVersionOf(file);
      expect(version).toBeGreaterThanOrEqual(READABLE_BY_1_5.min);
      expect(version).toBeLessThanOrEqual(READABLE_BY_1_5.max);
   });

   it("writes a Malloy-built instance's file, and a file it ATTACHes, in a storage version a DuckDB 1.5 rollback opens", async () => {
      const file = path.join(dir, "f.duckdb");
      const attached = path.join(dir, "attached.duckdb");
      const connection = new DuckDBConnection({
         name: "duckdb",
         databasePath: file,
      });
      try {
         await connection.runSQL("CREATE TABLE kept AS SELECT 1 AS id");
         await connection.runSQL(`ATTACH '${attached}' AS a`);
         await connection.runSQL("CREATE TABLE a.kept AS SELECT 1 AS id");
         await connection.runSQL("CHECKPOINT");
         await connection.runSQL("CHECKPOINT a");
      } finally {
         await connection.close();
      }
      for (const written of [file, attached]) {
         const version = await releasedStorageVersionOf(written);
         expect(version).toBeGreaterThanOrEqual(READABLE_BY_1_5.min);
         expect(version).toBeLessThanOrEqual(READABLE_BY_1_5.max);
      }
   });

   it("is what keeps the file readable: DuckDB 2.0's own default writes a version 1.5 refuses", async () => {
      const file = path.join(dir, "latest.duckdb");
      const instance = await DuckDBInstance.create(file);
      const connection = await instance.connect();
      await connection.run("CREATE TABLE kept AS SELECT 1 AS id");
      await connection.run("CHECKPOINT");
      connection.disconnectSync();
      instance.closeSync();
      // When this fails, 2.0's default format is readable by 1.5 and the pin is no longer needed.
      expect(storageVersionOf(file)).toBeGreaterThan(READABLE_BY_1_5.max);
   });
});
