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
import {
   boundedRows,
   INTERNAL_READ_ROW_LIMIT,
   InternalReadTooLargeError,
   NotABoundedReadError,
   runSQLBounded,
} from "./bounded_sql";
import { isDatabaseAttached } from "../connections/connection";
import {
   recordedCatalogSettings,
   recordedSchemaPaths,
   recordManagedScope,
   ScopeContainmentError,
   storageSecretScope,
   tablePartitionKeys,
} from "../connections/types/ducklake_catalog";
import { runInternalSQL } from "../duckdb/duckdb_lockdown";
import {
   type IncrementalLineage,
   probeTargetColumns,
   warehouseDeltaTarget,
} from "../materialization/run/incremental_apply";
import { mixedKeyTypes } from "../materialization/run/key_type_probe";
import { markOwnedTable } from "../materialization/run/table_ownership";
import { parseOwnedTableComment } from "../materialization/run/table_mark_sql";
import { databaseTableSite } from "../materialization/run/table_site";
import { catalogIO } from "../materialization/serve/collation/catalog_io";
import { DUCKDB_COLLATION } from "../materialization/serve/collation/duckdb";
import { managedTablesReadableOn } from "../connections/same_catalog_tables";

const ELEVEN = Array.from({ length: 11 }, (_, i) => i);

// A file of its own per connection: every `:memory:` DuckDBConnection in a
// process shares one instance (the share key leaves out the connection's
// name), which outlives this file while any other spec holds a connection
// to it. The schemas, the COLLATE NOCASE table and the databases attached
// here would then be seen by later specs that read the instance's catalog.
const DUCKDB_DIR = mkdtempSync(join(tmpdir(), "bounded-sql-"));
let duckdbFiles = 0;
afterAll(() => rmSync(DUCKDB_DIR, { recursive: true, force: true }));

function duckdb(): DuckDBConnection {
   return new DuckDBConnection(
      `bounded_${Date.now()}_${Math.random()}`,
      join(DUCKDB_DIR, `${duckdbFiles++}.duckdb`),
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

   it("refuses a scope whose listed schema reaches an eleventh, unlisted schema's files", async () => {
      // s10, the catalog's twelfth schema, keeps its files under s0's.
      await lake.runSQL(
         `UPDATE "__ducklake_metadata_credible".ducklake_schema SET path = 's0/inner/' WHERE schema_name = 's10'`,
      );
      const schemaPaths = await recordedSchemaPaths(
         lake,
         "credible",
         undefined,
      );
      expect(() =>
         storageSecretScope({
            catalog: "credible",
            configuredDataPath: `${data}/`,
            schemaPaths,
            readableSchemas: ["s0"],
            readOnly: true,
            managed: true,
         }),
      ).toThrow(ScopeContainmentError);
   });
});

/**
 * A DuckDB connection whose every read fills whatever row limit it is
 * asked for, so each read below overflows its bound.
 */
function overflowing(row: (i: number) => Record<string, unknown>) {
   return {
      runSQL: async (_sql: string, options?: { rowLimit?: number }) => ({
         rows: Array.from({ length: options?.rowLimit ?? 10 }, (_, i) =>
            row(i),
         ),
      }),
   } as unknown as DuckDBConnection;
}

describe("a read past the bound refuses", () => {
   it("the managed scope check, when a table lists more files than the bound", async () => {
      const managed = {};
      recordManagedScope(managed, "credible", ["s3://lake/main/"]);
      const destination = {
         runSQL: async (sql: string, options?: { rowLimit?: number }) => {
            if (sql.includes("ducklake_list_files")) {
               return {
                  rows: Array.from(
                     { length: options?.rowLimit ?? 10 },
                     (_, i) => ({
                        data_file: `s3://lake/main/t/${i}.parquet`,
                        delete_file: null,
                     }),
                  ),
               };
            }
            return {
               rows: [
                  {
                     snapshot_id: 1,
                     table_schema: "main",
                     table_name: "t",
                     table_type: "BASE TABLE",
                  },
               ],
            };
         },
      } as unknown as DuckDBConnection;
      await expect(
         managedTablesReadableOn(destination, managed, {
            connection: "credible",
            tables: [["credible", "main", "t"]],
         }),
      ).rejects.toBeInstanceOf(InternalReadTooLargeError);
   });

   it("the containment check, when the catalog records more schemas than the bound", async () => {
      await expect(
         recordedSchemaPaths(
            overflowing((i) => ({
               schema_name: `s${i}`,
               path: `s${i}/`,
               path_is_relative: true,
            })),
            "credible",
            undefined,
         ),
      ).rejects.toBeInstanceOf(InternalReadTooLargeError);
   });

   it("is at the bound, not before it", async () => {
      const connection = {
         runSQL: async () => ({
            rows: Array.from({ length: INTERNAL_READ_ROW_LIMIT }, () => ({})),
         }),
      };
      expect((await boundedRows(connection, "SELECT 1")).length).toBe(
         INTERNAL_READ_ROW_LIMIT,
      );
   });
});

describe("a stored DuckDB table's collation", () => {
   const connection = duckdb();
   afterAll(() => connection.close());

   it("reads the definition of an eleventh table of the same name", async () => {
      for (const i of ELEVEN.slice(0, 10)) {
         await connection.runSQL(`CREATE SCHEMA a${i}`);
         await connection.runSQL(`CREATE TABLE a${i}.t (v VARCHAR)`);
      }
      await connection.runSQL("CREATE SCHEMA z");
      await connection.runSQL("CREATE TABLE z.t (v VARCHAR COLLATE nocase)");
      expect(
         await DUCKDB_COLLATION.storedTable(catalogIO(connection), "z.t"),
      ).toBe("unknown");
   });
});

/**
 * A Trino or Presto connection as its Malloy driver runs a statement: given
 * a `rowLimit`, it wraps the statement in `SELECT * FROM (…) LIMIT n`.
 */
function wrappingDriver(dialectName: "trino" | "presto") {
   const sent: string[] = [];
   return {
      sent,
      connection: {
         dialectName,
         runSQL: async (sql: string, options: { rowLimit?: number } = {}) => {
            sent.push(
               options.rowLimit
                  ? `SELECT * FROM(${sql}) LIMIT ${options.rowLimit}`
                  : sql,
            );
            return { rows: [] };
         },
      },
   };
}

describe.each(["trino", "presto"] as const)("on %s", (dialect) => {
   it("sends the ownership mark unwrapped, and marks the table", async () => {
      const { sent, connection } = wrappingDriver(dialect);
      await markOwnedTable(
         databaseTableSite(connection as never),
         "cat.sch.t",
         "env/pkg",
      );
      const mark = sent.find((sql) => /COMMENT ON TABLE/i.test(sql));
      expect(mark).toBeDefined();
      expect(mark).toStartWith("COMMENT ON TABLE");
      // The comment the mark writes reads back as this package's.
      expect(parseOwnedTableComment(mark?.match(/ IS '(.*)'$/)?.[1])).toBe(
         "env/pkg",
      );
   });

   it("refuses a bounded read it would wrap into nonsense", async () => {
      const { sent, connection } = wrappingDriver(dialect);
      await expect(
         runSQLBounded(connection, "SHOW TABLES"),
      ).rejects.toBeInstanceOf(NotABoundedReadError);
      await runSQLBounded(connection, "SELECT 1");
      expect(sent).toEqual([
         `SELECT * FROM(SELECT 1) LIMIT ${INTERNAL_READ_ROW_LIMIT + 1}`,
      ]);
   });
});

describe("runSQLBounded refuses what is not one read", () => {
   const connection = { runSQL: async () => ({ rows: [] }) };
   for (const sql of [
      "COMMENT ON TABLE t IS 'x'",
      "CREATE TABLE t AS SELECT 1",
      "CALL ducklake_cleanup_old_files('lake')",
      "INSERT INTO t SELECT 1",
      "SET threads = 4; SELECT 1",
      "  -- a note\n  DROP TABLE t",
   ]) {
      it(sql.trim(), async () => {
         await expect(runSQLBounded(connection, sql)).rejects.toBeInstanceOf(
            NotABoundedReadError,
         );
      });
   }

   it("but runs one read, a trailing semicolon or a quoted one included", async () => {
      for (const sql of [
         "SELECT 1;",
         "SELECT ';' AS c -- ; DROP",
         "(SELECT 1)",
         "/* x */ WITH a AS (SELECT 1) SELECT * FROM a",
         "DESCRIBE t",
      ]) {
         expect(await boundedRows(connection, sql)).toEqual([]);
      }
   });
});
