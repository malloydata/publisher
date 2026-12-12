// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Against a real Postgres: DuckDB's sessions to a DuckLake catalog kept in
 * Postgres are capped at DUCKLAKE_CATALOG_SESSIONS (2), because at 1 a
 * DuckLake transaction that reads its catalog again (`postgres_query` on the
 * metadata catalog, as an extract's generation does) waits on itself.
 * Skipped where PUBLISHER_TEST_POSTGRES_URL is unset.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { Client } from "pg";
import {
   DUCKLAKE_CATALOG_SESSIONS,
   ducklakeMetadataCatalog,
} from "./dialects/ducklake";
import { capPostgresAttachPool } from "./postgres_conninfo";
import { withRolledBackTransaction } from "../test_helpers/rolled_back_transaction";

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!url)("a DuckLake catalog in Postgres, capped", () => {
   const created: string[] = [];
   const dirs: string[] = [];

   afterAll(async () => {
      // Every database is dropped, then any drop that failed is reported, so
      // a run that leaves one behind says so.
      const failures: unknown[] = [];
      const admin = new Client({ connectionString: url });
      await admin.connect();
      for (const db of created) {
         await admin
            .query(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch((error: unknown) => failures.push(error));
      }
      await admin.end();
      for (const dir of dirs) fs.rmSync(dir, { recursive: true, force: true });
      if (failures.length > 0) {
         throw new AggregateError(failures, "a test database was not dropped");
      }
   });

   /** A transaction that writes the lake and reads its catalog, at `sessions`. */
   async function writeThenReadCatalog(sessions: number): Promise<string> {
      const parsed = new URL(url!);
      const database = `lake_cap_${sessions}_${process.pid}_${Date.now()}`;
      const admin = new Client({ connectionString: url });
      await admin.connect();
      await admin.query(`CREATE DATABASE ${database}`);
      await admin.end();
      created.push(database);
      const dataPath = fs.mkdtempSync(path.join(os.tmpdir(), "lake-cap-"));
      dirs.push(dataPath);
      const duck = new DuckDBConnection({
         name: `lake_cap_${sessions}`,
         databasePath: ":memory:",
      });
      try {
         await duck.runSQL("INSTALL postgres; LOAD postgres;");
         await duck.runSQL("INSTALL ducklake; LOAD ducklake;");
         // Each libpq value quoted, then the whole string as a SQL literal,
         // so a password with a quote or a backslash still attaches.
         const value = (v: string) =>
            `'${v.replace(/\\/g, "\\\\").replace(/'/g, "\\'")}'`;
         const conninfo = [
            `host=${value(parsed.hostname)}`,
            `port=${value(parsed.port || "5432")}`,
            `user=${value(decodeURIComponent(parsed.username))}`,
            `password=${value(decodeURIComponent(parsed.password))}`,
            `dbname=${value(database)}`,
         ].join(" ");
         const literal = (v: string) => `'${v.replace(/'/g, "''")}'`;
         await duck.runSQL(
            `ATTACH ${literal(`ducklake:postgres:${conninfo}`)} AS lake (DATA_PATH ${literal(`${dataPath}/`)})`,
         );
         await capPostgresAttachPool(
            duck,
            ducklakeMetadataCatalog("lake"),
            sessions,
         );
         // A short wait, so the deadlock at 1 fails in seconds.
         await duck.runSQL(
            `FROM postgres_configure_pool(catalog_name = '${ducklakeMetadataCatalog("lake")}', wait_timeout_millis = 3000)`,
         );
         await duck.runSQL(
            "CREATE TABLE lake.t AS SELECT range AS i FROM range(10)",
         );
         await withRolledBackTransaction(
            (sql) => duck.runSQL(sql),
            async () => {
               await duck.runSQL(
                  "INSERT INTO lake.t SELECT range FROM range(5)",
               );
               await duck.runSQL(
                  `SELECT * FROM postgres_query('${ducklakeMetadataCatalog("lake")}', 'SELECT count(*) FROM ducklake_snapshot')`,
               );
            },
            { commit: true },
         );
         return "committed";
      } catch (error) {
         return error instanceof Error ? error.message : String(error);
      } finally {
         // Detach before afterAll drops the database (the transaction the
         // wait at 1 left open is rolled back by withRolledBackTransaction):
         // a DuckDB transaction left open over a Postgres session the server
         // then terminates aborts the process when it is rolled back.
         await duck.runSQL("DETACH lake").catch(() => undefined);
         await duck.close();
      }
   }

   it("waits on itself at one session", async () => {
      expect(await writeThenReadCatalog(1)).toContain(
         "Connection pool timeout",
      );
   });

   it("commits at the cap it is given", async () => {
      expect(DUCKLAKE_CATALOG_SESSIONS).toBe(2);
      expect(await writeThenReadCatalog(DUCKLAKE_CATALOG_SESSIONS)).toBe(
         "committed",
      );
   });
});
