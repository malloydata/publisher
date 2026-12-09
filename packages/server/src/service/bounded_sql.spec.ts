// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Internal reads past the driver's default row cap. A DuckDB connection's
 * `runSQL` returns 10 rows unless told otherwise, so each read here is given
 * more rows than that, on a real connection, and must see them all.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { boundedRows, InternalReadTooLargeError } from "./bounded_sql";
import { isDatabaseAttached } from "./connection";
import {
   recordedCatalogSettings,
   recordedSchemaPaths,
   recordManagedScope,
   tablePartitionKeys,
} from "./dialects/ducklake_catalog";
import { runInternalSQL } from "./duckdb_lockdown";
import {
   type IncrementalLineage,
   probeTargetColumns,
   warehouseDeltaTarget,
} from "./materialization/run/incremental_apply";
import { mixedKeyTypes } from "./materialization/run/key_type_probe";
import { managedTablesReadableOn } from "./same_catalog_tables";

const ELEVEN = Array.from({ length: 11 }, (_, i) => i);

function duckdb(): DuckDBConnection {
   return new DuckDBConnection(
      `bounded_${Date.now()}_${Math.random()}`,
      ":memory:",
   );
}

describe("runSQLBounded", () => {
   const connection = duckdb();
   afterAll(() => connection.close());
   const range = (n: number) => `SELECT * FROM range(${n}) t(i)`;

   it("reads every row past the driver's default", async () => {
      expect((await boundedRows(connection, range(11))).length).toBe(11);
      expect(
         (await boundedRows(connection, range(5), { maxRows: 5 })).length,
      ).toBe(5);
   });

   it("refuses a result past its limit rather than read it in part", async () => {
      await expect(
         boundedRows(connection, range(6), { maxRows: 5 }),
      ).rejects.toBeInstanceOf(InternalReadTooLargeError);
      await expect(
         runInternalSQL(connection, range(6), { maxRows: 5 }),
      ).rejects.toBeInstanceOf(InternalReadTooLargeError);
   });
});

describe("isDatabaseAttached", () => {
   const connection = duckdb();
   afterAll(() => connection.close());

   it("finds a database listed after ten others", async () => {
      for (const i of ELEVEN) {
         await connection.runSQL(`ATTACH ':memory:' AS db${i}`);
      }
      await connection.runSQL("ATTACH ':memory:' AS zz");
      expect(await isDatabaseAttached(connection, "zz")).toBe(true);
      expect(await isDatabaseAttached(connection, "zzz")).toBe(false);
   });
});

describe("mixedKeyTypes", () => {
   const connection = duckdb();
   afterAll(() => connection.close());

   it("reads the types of a sixth key, its probe's eleventh and twelfth columns", async () => {
      const keys = Array.from({ length: 6 }, (_, i) => i);
      const sql =
         "SELECT " +
         keys
            .map((i) =>
               i < 5
                  ? `1::BIGINT AS k${i}_joined, 1::BIGINT AS k${i}_joining`
                  : `1::HUGEINT AS k${i}_joined, 1::UHUGEINT AS k${i}_joining`,
            )
            .join(", ");
      expect(await mixedKeyTypes(connection, sql, 6)).toEqual({
         index: 5,
         types: ["HUGEINT", "UHUGEINT"],
      });
   });
});

describe("an incremental build's column reads", () => {
   const connection = duckdb();
   afterAll(() => connection.close());
   // As a database build runs them: the connection's own runSQL.
   const runner = (sql: string, options?: { rowLimit?: number }) =>
      connection.runSQL(sql, options);
   const columns = ELEVEN.map((i) => `c${i}`);

   it("reads every column of the target table and of the delta", async () => {
      await connection.runSQL(
         `CREATE TABLE wide AS SELECT ${columns.map((c) => `1::INTEGER AS ${c}`).join(", ")}`,
      );
      const target = await probeTargetColumns(runner, "duckdb", "wide");
      expect(target.columns).toEqual(columns);
      const delta = await warehouseDeltaTarget({
         dialect: "duckdb",
         runner,
         quotedTablePath: "wide",
         lineage: { physicalTableName: "wide" } as IncrementalLineage,
         sourceSQL: "SELECT * FROM wide",
      }).deltaColumnTypes!("SELECT * FROM wide", columns);
      expect([...(delta.types?.keys() ?? [])]).toEqual(columns);
   });
});

/** A DuckLake catalog `credible` on local files, its data under `data`. */
describe("DuckLake catalog reads", () => {
   let dir: string;
   let data: string;
   let lake: DuckDBConnection;
   const count = async (sql: string) =>
      Number((await boundedRows(lake, sql))[0].n);

   beforeAll(async () => {
      dir = mkdtempSync(join(tmpdir(), "bounded-sql-"));
      data = join(dir, "data");
      mkdirSync(join(dir, "hr"), { recursive: true });
      lake = duckdb();
      await lake.runSQL("INSTALL ducklake");
      await lake.runSQL("LOAD ducklake");
      await lake.runSQL(
         `ATTACH 'ducklake:${join(dir, "catalog.ducklake")}' AS credible (DATA_PATH '${data}/', DATA_INLINING_ROW_LIMIT 0)`,
      );
      await lake.runSQL("CREATE TABLE credible.main.customers (id INTEGER)");
      // Ten files under main, one write each.
      for (let i = 0; i < 10; i++) {
         await lake.runSQL(`INSERT INTO credible.main.customers VALUES (${i})`);
      }
      // The eleventh, registered from outside the connection's scope.
      const outside = join(dir, "hr", "salaries.parquet");
      await lake.runSQL(
         `COPY (SELECT 99 AS id) TO '${outside}' (FORMAT parquet)`,
      );
      await lake.runSQL(
         `CALL ducklake_add_data_files('credible', 'customers', '${outside}', schema => 'main')`,
      );
      for (const i of ELEVEN) {
         await lake.runSQL(`CREATE TABLE credible.main.t${i} (id INTEGER)`);
         await lake.runSQL(`CREATE SCHEMA credible.s${i}`);
      }
      await lake.runSQL(
         `CREATE TABLE credible.main.wide (${ELEVEN.map((i) => `c${i} INTEGER`).join(", ")})`,
      );
      await lake.runSQL(
         `ALTER TABLE credible.main.wide SET PARTITIONED BY (${ELEVEN.map((i) => `c${i}`).join(", ")})`,
      );
      // Each a global setting the catalog records.
      for (const [option, value] of [
         ["parquet_compression", "'zstd'"],
         ["parquet_version", "2"],
         ["parquet_compression_level", "3"],
         ["parquet_row_group_size", "10000"],
         ["target_file_size", "'1MB'"],
         ["require_commit_message", "false"],
         ["rewrite_delete_threshold", "0.5"],
         ["per_thread_output", "false"],
      ]) {
         await lake.runSQL(`CALL credible.set_option('${option}', ${value})`);
      }
   });

   afterAll(async () => {
      await lake.close();
      rmSync(dir, { recursive: true, force: true });
   });

   const managed = () => {
      const m = {};
      recordManagedScope(m, "credible", [`${data}/main/`]);
      return m;
   };

   it("refuses a table whose eleventh file lies outside the managed scope", async () => {
      expect(
         await count(
            "SELECT count(*) AS n FROM ducklake_list_files('credible', 'customers', schema => 'main')",
         ),
      ).toBe(11);
      expect(
         await managedTablesReadableOn(lake, managed(), {
            connection: "credible",
            tables: [["credible", "main", "customers"]],
         }),
      ).toBe(false);
   });

   it("admits more base tables than the cap, all in scope", async () => {
      expect(
         await managedTablesReadableOn(lake, managed(), {
            connection: "credible",
            tables: ELEVEN.map((i) => ["credible", "main", `t${i}`] as const),
         }),
      ).toBe(true);
   });

   it("reads every schema's recorded path", async () => {
      const paths = await recordedSchemaPaths(lake, "credible", undefined);
      expect(paths.size).toBe(12);
      expect(paths.has("s10")).toBe(true);
   });

   it("reads every recorded catalog setting", async () => {
      const settings = await recordedCatalogSettings(
         lake,
         "credible",
         undefined,
      );
      const recorded = await count(
         'SELECT count(*) AS n FROM "__ducklake_metadata_credible".ducklake_metadata WHERE scope IS NULL',
      );
      expect(recorded).toBeGreaterThan(10);
      expect(Object.keys(settings).length).toBe(recorded);
      expect(settings.data_path).toBeDefined();
   });

   it("reads every key of a partition spec", async () => {
      const keys = await tablePartitionKeys(
         lake,
         "credible",
         undefined,
         "main",
         "wide",
      );
      expect(keys.map((k) => k.column)).toEqual(ELEVEN.map((i) => `c${i}`));
   });
});
