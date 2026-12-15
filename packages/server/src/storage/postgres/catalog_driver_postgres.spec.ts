// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The catalog driver on a real Postgres. Opt-in: set PUBLISHER_TEST_POSTGRES_URL
// to a superuser URL; the spec creates a database of its own and drops it.

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import { DuckDBConnection } from "../duckdb/DuckDBConnection";
import { numberedParams } from "./numbered_params";
import { initializeSchema } from "../duckdb/schema";
import { readLedger } from "../migrations/runner";
import { PostgresCatalogDriver } from "./PostgresCatalogDriver";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe("numberedParams", () => {
   it("numbers each parameter in order", () => {
      expect(
         numberedParams("SELECT * FROM t WHERE a = ? AND b IN (?, ?)"),
      ).toBe("SELECT * FROM t WHERE a = $1 AND b IN ($2, $3)");
   });

   it("leaves a question mark in a string, an identifier or a comment alone", () => {
      expect(
         numberedParams(
            `SELECT '?', 'it''s ?', "col?" FROM t -- why?\nWHERE a = ? /* or ? */ AND b = ?`,
         ),
      ).toBe(
         `SELECT '?', 'it''s ?', "col?" FROM t -- why?\nWHERE a = $1 /* or ? */ AND b = $2`,
      );
   });
});

describe.skipIf(!PG_URL)("PostgresCatalogDriver", () => {
   const database = `catalog_driver_spec_${Date.now()}`;
   let driver: PostgresCatalogDriver;

   async function admin<T>(fn: (c: Client) => Promise<T>): Promise<T> {
      const c = new Client({ connectionString: PG_URL });
      await c.connect();
      try {
         return await fn(c);
      } finally {
         await c.end();
      }
   }

   beforeAll(async () => {
      await admin((c) => c.query(`CREATE DATABASE ${database}`));
      const url = new URL(PG_URL!);
      url.pathname = `/${database}`;
      driver = new PostgresCatalogDriver(url.toString());
   });

   afterAll(async () => {
      await driver?.close();
      await admin((c) => c.query(`DROP DATABASE IF EXISTS ${database}`));
   });

   it("keeps its own session settings when the URL carries options of its own", async () => {
      const url = new URL(PG_URL!);
      url.pathname = `/${database}`;
      url.searchParams.set("options", "-c statement_timeout=5000");
      const scoped = new PostgresCatalogDriver(url.toString(), {
         searchPath: "pg_catalog",
      });
      try {
         const row = await scoped.get<Record<string, string>>(
            "SELECT current_setting('search_path') AS search_path, current_setting('TimeZone') AS tz, current_setting('statement_timeout') AS st",
         );
         expect(row).toEqual({
            search_path: "pg_catalog",
            tz: "UTC",
            st: "5s",
         });
      } finally {
         await scoped.close();
      }
   });

   it("reads a foreign key as a constraint on its own column, not the column it references", async () => {
      await driver.run(
         "CREATE TABLE fk_parent (id INTEGER PRIMARY KEY, label VARCHAR UNIQUE)",
      );
      await driver.run(
         "CREATE TABLE fk_child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES fk_parent(id), n INTEGER CHECK (n > 0))",
      );
      const { constrained } = await driver.readShape();
      expect(constrained.get("fk_child.parent_id")).toEqual(["FOREIGN KEY"]);
      expect(constrained.get("fk_parent.id")).toEqual(["PRIMARY KEY"]);
      expect(constrained.get("fk_parent.label")).toEqual(["UNIQUE"]);
      expect(constrained.get("fk_child.n")).toEqual(["CHECK"]);
   });

   it("migrates a schema holding another application's projects and workload_log tables without dropping either", async () => {
      const schema = `shared_${Date.now()}`;
      await driver.run(`CREATE SCHEMA "${schema}"`);
      const url = new URL(PG_URL!);
      url.pathname = `/${database}`;
      const shared = new PostgresCatalogDriver(url.toString(), {
         searchPath: schema,
      });
      try {
         // What migration 0001 reads as a 0.0.195 store in publisher.db.
         await shared.run("CREATE TABLE projects (id INTEGER PRIMARY KEY)");
         await shared.run("INSERT INTO projects VALUES (1)");
         // What 0015 would adopt and 0018 drop: only publisher.db held one.
         await shared.run("CREATE TABLE workload_log (id INTEGER PRIMARY KEY)");
         await shared.run("INSERT INTO workload_log VALUES (2)");
         await initializeSchema(shared);
         expect(await shared.all("SELECT id FROM projects")).toEqual([
            { id: 1 },
         ]);
         expect(await shared.all("SELECT id FROM workload_log")).toEqual([
            { id: 2 },
         ]);
         // Recorded, so the ledger has no gap.
         const ledger = await readLedger(shared);
         expect(ledger.map((row) => row.version)).toEqual(
            expect.arrayContaining([1, 15, 18]),
         );
      } finally {
         await shared.close();
         await driver.run(`DROP SCHEMA "${schema}" CASCADE`);
      }
   });

   it("refuses a schema whose schema_migrations is another tool's, and leaves it, even on a reset", async () => {
      const schema = `foreign_ledger_${Date.now()}`;
      await driver.run(`CREATE SCHEMA "${schema}"`);
      const url = new URL(PG_URL!);
      url.pathname = `/${database}`;
      const shared = new PostgresCatalogDriver(url.toString(), {
         searchPath: schema,
      });
      try {
         // golang-migrate's ledger, and one with a version and a checksum
         // like Publisher's, but not its other columns.
         for (const ddl of [
            "CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, dirty BOOLEAN NOT NULL)",
            "CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, checksum VARCHAR NOT NULL)",
         ]) {
            await shared.run("DROP TABLE IF EXISTS schema_migrations");
            await shared.run(ddl);
            await shared.run(
               ddl.includes("dirty")
                  ? "INSERT INTO schema_migrations VALUES (7, false)"
                  : "INSERT INTO schema_migrations VALUES (7, 'abc')",
            );
            for (const reinit of [false, true]) {
               const err = await initializeSchema(shared, reinit).catch(
                  (e: unknown) => e,
               );
               expect(String(err)).toContain("is not Publisher's");
            }
            expect(
               await shared.all("SELECT version FROM schema_migrations"),
            ).toEqual([{ version: 7n }]);
         }
      } finally {
         await shared.close();
         await driver.run(`DROP SCHEMA "${schema}" CASCADE`);
      }
   });

   it("reads each value as the embedded store does", async () => {
      const ddl =
         "CREATE TABLE typed (b BIGINT, j JSON, ts TIMESTAMP, f BOOLEAN, i INTEGER)";
      const insert =
         "INSERT INTO typed VALUES (9007199254740993, '{\"a\":1}', TIMESTAMP '2026-12-12 10:11:12.123', true, 7)";
      await driver.run(ddl);
      await driver.run(insert);
      const fromPostgres = await driver.get<Record<string, unknown>>(
         "SELECT * FROM typed",
      );

      const duck = new DuckDBConnection(":memory:");
      await duck.initialize();
      try {
         await duck.run(ddl);
         await duck.run(insert);
         const fromDuckDB = await duck.get<Record<string, unknown>>(
            "SELECT * FROM typed",
         );
         expect(fromPostgres).toEqual(fromDuckDB);
      } finally {
         await duck.close();
      }
      expect(fromPostgres?.b).toBe(9007199254740993n);
      expect(fromPostgres?.j).toBe('{"a":1}');
      expect((fromPostgres?.ts as Date).toISOString()).toBe(
         "2026-12-12T10:11:12.123Z",
      );
   });

   it("writes a Date parameter as UTC", async () => {
      await driver.run("CREATE TABLE stamped (ts TIMESTAMP)");
      const at = new Date("2026-12-12T23:30:00.000Z");
      await driver.run("INSERT INTO stamped VALUES (?)", [at]);
      const row = await driver.get<{ ts: Date }>("SELECT ts FROM stamped");
      expect(row?.ts.toISOString()).toBe(at.toISOString());
   });

   it("commits a transaction's statements together, or none of them", async () => {
      await driver.run("CREATE TABLE tx_t (id INTEGER PRIMARY KEY)");
      await driver
         .transaction(async (tx) => {
            await tx.run("INSERT INTO tx_t VALUES (?)", [1]);
            await tx.run("INSERT INTO tx_t VALUES (?)", [1]);
         })
         .catch(() => undefined);
      expect(await driver.all("SELECT id FROM tx_t")).toEqual([]);
      await driver.transaction(async (tx) => {
         await tx.run("INSERT INTO tx_t VALUES (?)", [1]);
         await tx.run("INSERT INTO tx_t VALUES (?)", [2]);
      });
      expect(
         (
            await driver.all<{ id: number }>("SELECT id FROM tx_t ORDER BY id")
         ).map((r) => r.id),
      ).toEqual([1, 2]);
   });

   it("tells a duplicate key from any other failure", async () => {
      await driver.run("CREATE TABLE uniq (id INTEGER PRIMARY KEY)");
      await driver.run("INSERT INTO uniq VALUES (1)");
      const duplicate = await driver
         .run("INSERT INTO uniq VALUES (1)")
         .catch((e: unknown) => e);
      const missing = await driver
         .run("INSERT INTO no_such_table VALUES (1)")
         .catch((e: unknown) => e);
      expect(driver.isUniqueViolation(duplicate)).toBe(true);
      expect(driver.isUniqueViolation(missing)).toBe(false);
   });
});
