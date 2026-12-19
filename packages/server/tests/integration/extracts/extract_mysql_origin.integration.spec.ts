// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A MySQL extract origin against a real MySQL (8.4 in CI): the describe of
 * an extract query's columns, from a prepared statement that never runs,
 * on a session that takes one statement only; and a full generation built
 * from it into a DuckLake catalog in Postgres, every value held exactly
 * (an unsigned BIGINT past 2^63, a DECIMAL(38,10), a TINYINT(1) holding 2,
 * TIMESTAMP and DATETIME to the microsecond, in UTC).
 *
 * Opt-in: set PUBLISHER_TEST_MYSQL_URL to a MySQL server the test may
 * create and drop a database and a user on, and PUBLISHER_TEST_POSTGRES_URL
 * to a Postgres server it may create and drop databases on (the build
 * only).
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { MySQLConnection } from "@malloydata/db-mysql";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import mysql from "mysql2/promise";
import type { components } from "../../../src/api";
import { escapeSQL } from "../../../src/service/duckdb/duckdb_session_setup";
import { describeExtractColumns } from "../../../src/service/extracts/describe_extract";
import type { PlannedExtract } from "../../../src/service/materialization/domain/extract_generation";
import { checkExtractInstructions } from "../../../src/service/materialization/domain/extract_instructions";
import type { ManifestEntry } from "../../../src/service/materialization/domain/types";
import { type ExtractBuildContext } from "../../../src/service/materialization/run/extract_build";
import { buildExtracts } from "../../../src/test_helpers/extract_builds";
import type { OriginDescribe } from "../../../src/service/materialization/host";
import { tempDir } from "../../harness/spawn_server";

setDefaultTimeout(180_000);

type ApiConnection = components["schemas"]["Connection"];

const mysqlUrl = process.env.PUBLISHER_TEST_MYSQL_URL;
const pgUrl = process.env.PUBLISHER_TEST_POSTGRES_URL;

const token = Math.random().toString(36).slice(2, 8);
const db = `xo_${token}`;
const reader = `xo_reader_${token}`;
const readerPassword = `Rk${token}Wq7vZp`;

/** The origin table: every type the build maps, one row of edge values. */
const SEED = [
   `CREATE DATABASE ${db} DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci`,
   `CREATE TABLE ${db}.t (
      id INT PRIMARY KEY,
      flag TINYINT(1), tu TINYINT UNSIGNED, si SMALLINT, mu MEDIUMINT UNSIGNED,
      iu INT UNSIGNED, bi BIGINT, bu BIGINT UNSIGNED,
      d10_2 DECIMAL(10,2), d38 DECIMAL(38,10), d65 DECIMAL(65,30),
      f FLOAT, db DOUBLE, b1 BIT(1), yr YEAR,
      dt DATE, dtm6 DATETIME(6), ts6 TIMESTAMP(6) NULL, tm TIME,
      name VARCHAR(20), code VARCHAR(20) COLLATE utf8mb4_0900_bin,
      padded VARCHAR(20) COLLATE utf8mb4_bin, cs VARCHAR(20) COLLATE utf8mb4_0900_as_cs,
      e ENUM('b','a'), vb VARBINARY(8), j JSON
   )`,
   `INSERT INTO ${db}.t VALUES (1, 2, 255, -32768, 16777215, 4294967295,
      -9223372036854775808, 18446744073709551615, 12345678.91,
      1234567890123456789012345678.0123456789, 1.5, 0.1, 0.1, b'1', 2155,
      '2024-02-29', '2024-02-29 12:34:56.123456', '2024-02-29 12:34:56.654321',
      '838:59:59', 'Acme', 'Acme', 'x', 'y', 'a', x'00ff', '{"a": 1}')`,
   `INSERT INTO ${db}.t (id, name) VALUES (2, 'b')`,
   `CREATE TABLE ${db}.inc (id INT PRIMARY KEY, ts TIMESTAMP(6) NULL, dtm DATETIME(6))`,
   `INSERT INTO ${db}.inc VALUES (1, '2026-01-01 00:00:00.000001', '2026-01-01 00:00:00'), (2, '2026-01-02 00:00:00.500000', '2026-01-02 00:00:00')`,
   `CREATE TABLE ${db}.agg (id INT PRIMARY KEY, v VARCHAR(20))`,
   `INSERT INTO ${db}.agg WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) SELECT i, CONCAT('välue_', i) FROM n`,
   `CREATE TABLE ${db}.zero (id INT PRIMARY KEY, dt DATE)`,
   "SET SESSION sql_mode = ''",
   `INSERT INTO ${db}.zero VALUES (1, '2026-01-01'), (2, '0000-00-00')`,
   `CREATE USER '${reader}'@'%' IDENTIFIED BY '${readerPassword}'`,
   `GRANT SELECT ON ${db}.* TO '${reader}'@'%'`,
];

describe.skipIf(!mysqlUrl)("a MySQL extract origin", () => {
   let admin: mysql.Connection;
   let host: string;
   let port: number;

   const origin = () =>
      new MySQLConnection("my", {
         host,
         port,
         user: reader,
         password: readerPassword,
         database: db,
      });

   beforeAll(async () => {
      const u = new URL(mysqlUrl!);
      host = u.hostname;
      port = Number(u.port || 3306);
      admin = await mysql.createConnection({
         host,
         port,
         user: decodeURIComponent(u.username),
         password: decodeURIComponent(u.password),
      });
      for (const sql of SEED) await admin.query(sql);
   });

   afterAll(async () => {
      await admin?.query(`DROP DATABASE IF EXISTS ${db}`).catch(() => {});
      await admin?.query(`DROP USER IF EXISTS '${reader}'@'%'`).catch(() => {});
      await admin?.end();
   });

   const describeSql = async (sql: string, exactCompare: string[] = []) => {
      const c = origin();
      try {
         return await describeExtractColumns(
            c,
            { sql, columns: [] },
            { target: { queryName: "q" }, exactCompare },
         );
      } finally {
         await c.close();
      }
   };

   it("describes each column from the prepare, its type held exactly or refused with MySQL's own cast", async () => {
      const d = await describeSql(`SELECT * FROM ${db}.t`);
      expect(
         Object.fromEntries(
            d.columns.map((c) => [
               c.name,
               [c.originType, c.duckdbType ?? null],
            ]),
         ),
      ).toEqual({
         id: ["int", "INTEGER"],
         flag: ["tinyint(1)", "TINYINT"],
         tu: ["tinyint unsigned", "UTINYINT"],
         si: ["smallint", "SMALLINT"],
         mu: ["mediumint unsigned", "UINTEGER"],
         iu: ["int unsigned", "UINTEGER"],
         bi: ["bigint", "BIGINT"],
         bu: ["bigint unsigned", "UBIGINT"],
         d10_2: ["decimal(10,2)", "DECIMAL(10,2)"],
         d38: ["decimal(38,10)", "DECIMAL(38,10)"],
         d65: ["decimal(65,30)", null],
         f: ["float", "FLOAT"],
         db: ["double", "DOUBLE"],
         b1: ["bit(1)", "BOOLEAN"],
         yr: ["year", "INTEGER"],
         dt: ["date", "DATE"],
         dtm6: ["datetime(6)", "TIMESTAMP"],
         ts6: ["timestamp(6)", "TIMESTAMP"],
         tm: ["time", null],
         name: ["varchar(20)", null],
         code: ["varchar(20)", "VARCHAR"],
         padded: ["varchar(20)", null],
         cs: ["varchar(20)", null],
         e: ["enum('b','a')", null],
         vb: ["varbinary(8)", null],
         j: ["json", null],
      });
      expect(
         d.findings.map((f) => [f.location.column, f.code, f.fix[0]?.edits]),
      ).toEqual([
         [
            "d65",
            "extract-type-unmapped",
            [
               {
                  kind: "set_query_column",
                  queryName: "q",
                  column: "d65",
                  expression: 'd65::"DECIMAL(38,2)"',
               },
            ],
         ],
         [
            "tm",
            "extract-type-unmapped",
            [
               {
                  kind: "set_query_column",
                  queryName: "q",
                  column: "tm",
                  expression: 'tm::"CHAR"',
               },
            ],
         ],
         [
            "name",
            "extract-collation-unacknowledged",
            [
               {
                  kind: "set_column_compare",
                  queryName: "q",
                  column: "name",
                  value: "exact",
               },
            ],
         ],
         [
            "padded",
            "extract-collation-unacknowledged",
            [
               {
                  kind: "set_column_compare",
                  queryName: "q",
                  column: "padded",
                  value: "exact",
               },
            ],
         ],
         [
            "cs",
            "extract-collation-unacknowledged",
            [
               {
                  kind: "set_column_compare",
                  queryName: "q",
                  column: "cs",
                  value: "exact",
               },
            ],
         ],
         [
            "e",
            "extract-collation-unacknowledged",
            [
               {
                  kind: "set_column_compare",
                  queryName: "q",
                  column: "e",
                  value: "exact",
               },
            ],
         ],
         ["vb", "extract-type-unmapped", undefined],
         [
            "j",
            "extract-type-unmapped",
            [
               {
                  kind: "set_query_column",
                  queryName: "q",
                  column: "j",
                  expression: 'j::"CHAR"',
               },
            ],
         ],
      ]);
      expect(d.notices).toEqual([]);
   });

   it("reads a computed column's collation from the prepare, and accepts MySQL's casts", async () => {
      const d = await describeSql(
         `SELECT CONCAT(code, '') AS c, CAST(d65 AS DECIMAL(38,3)) AS d, CAST(tm AS CHAR) AS t, CONCAT(name, '') AS n FROM ${db}.t`,
         ["t"],
      );
      expect(
         Object.fromEntries(
            d.columns.map((c) => [c.name, c.duckdbType ?? null]),
         ),
      ).toEqual({ c: "VARCHAR", d: "DECIMAL(38,3)", t: "VARCHAR", n: null });
      expect(d.findings.map((f) => [f.location.column, f.code])).toEqual([
         ["n", "extract-collation-unacknowledged"],
      ]);
      const sums = await describeSql(
         `SELECT SUM(d10_2) AS s, SUM(bi) AS b, COUNT(*) AS n FROM ${db}.t`,
      );
      expect(
         sums.columns.map((c) => [c.name, c.originType, c.duckdbType]),
      ).toEqual([
         ["s", "decimal(32,2)", "DECIMAL(32,2)"],
         ["b", "decimal(41,0)", undefined],
         ["n", "bigint", "BIGINT"],
      ]);
   });

   it("prepares one statement only, and never runs it", async () => {
      for (const sql of [
         `SELECT 1 AS a; DROP TABLE ${db}.t`,
         `DELETE FROM ${db}.t`,
      ]) {
         const d = await describeSql(sql);
         expect([sql, d.findings[0]?.code]).toEqual([
            sql,
            "extract-origin-unreachable",
         ]);
      }
      // The statements above ran nowhere: the table still holds its rows.
      const [rows] = await admin.query(`SELECT count(*) AS n FROM ${db}.t`);
      expect(Number((rows as { n: number }[])[0].n)).toBe(2);
   });

   describe.skipIf(!pgUrl)("built into a DuckLake catalog", () => {
      const catalogDb = `extract_mysql_catalog_${token}`;
      let pgAdmin: PostgresConnection;
      let pg: {
         host: string;
         port: number;
         userName: string;
         password: string;
      };
      let dataPath: string;
      const cleanups: (() => void)[] = [];
      let context: ExtractBuildContext;

      const lake = async (sql: string) => {
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         try {
            await w.run(
               "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres; SET TimeZone = 'UTC';",
            );
            await w.run(
               `ATTACH '${escapeSQL(`ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}`)}' AS credible (DATA_PATH '${escapeSQL(dataPath)}')`,
            );
            return (await (await w.run(sql)).getRowObjectsJson()) as Record<
               string,
               unknown
            >[];
         } finally {
            w.closeSync();
            instance.closeSync();
         }
      };

      const describeOrigin: OriginDescribe = (connection, sql, options) =>
         describeExtractColumns(connection, { sql, columns: [] }, options);

      beforeAll(async () => {
         const parsed = new URL(pgUrl!);
         pg = {
            host: parsed.hostname,
            port: Number(parsed.port || 5432),
            userName: decodeURIComponent(parsed.username),
            password: decodeURIComponent(parsed.password),
         };
         pgAdmin = new PostgresConnection({
            name: "admin",
            connectionString: pgUrl!,
         });
         await pgAdmin.runSQL(`CREATE DATABASE ${catalogDb}`);
         const data = tempDir("extract-mysql-data-");
         cleanups.push(data.cleanup);
         dataPath = data.dir + "/";
         await lake("CREATE SCHEMA credible.extracts");
         const root = tempDir("extract-mysql-env-");
         cleanups.push(root.cleanup);
         const destination = (): ApiConnection => ({
            name: "credible",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: { ...pg, databaseName: catalogDb },
               },
               storage: { bucketUrl: dataPath },
               destinationSchema: "extracts",
            },
         });
         context = {
            owner: "e1/pkg",
            environment: {
               getApiConnection: (name) => {
                  if (name === "my") {
                     return {
                        name: "my",
                        type: "mysql",
                        mysqlConnection: {
                           host,
                           port,
                           user: reader,
                           password: readerPassword,
                           database: db,
                        },
                     };
                  }
                  if (name === "credible") {
                     return { ...destination(), managed: true };
                  }
                  throw new Error(`no connection ${name}`);
               },
               getStorageDestination: (name) => {
                  if (name === "credible") return destination();
                  throw new Error(`no destination ${name}`);
               },
               getEnvironmentPath: () => root.dir,
            },
            managedSchemas: async () => new Set(["main"]),
            // The build describes a MySQL origin's query again, as the
            // package does (materialization_service.ts).
            originConnection: async () => origin(),
            describeOrigin,
         };
      });

      afterAll(async () => {
         await pgAdmin
            ?.runSQL(`DROP DATABASE IF EXISTS ${catalogDb} WITH (FORCE)`)
            .catch(() => undefined);
         await pgAdmin?.close();
         for (const cleanup of cleanups) cleanup();
      });

      const COLUMNS =
         "id, flag, tu, si, mu, iu, bi, bu, d10_2, d38, f, db, b1, yr, dt, dtm6, ts6, code";

      const planned = (
         name = "mt",
         columns = COLUMNS,
         table = "t",
         over: Partial<PlannedExtract> = {},
      ): PlannedExtract => {
         const address = `${name}__x0123456789abcdef`;
         return {
            sourceEntityId: address,
            sourceID: `${name}_extract@a.malloy`,
            target: `credible.${name}`,
            connection: "credible",
            table: name,
            address,
            queryName: `${name}_extract`,
            modelPath: "a.malloy",
            line: 0,
            destination: { name: "credible", schema: "extracts" },
            originConnection: "my",
            originDialect: "mysql",
            sql: `SELECT ${columns} FROM \`${db}\`.\`${table}\` AS base`,
            columns: columns.split(", ").map((name) => ({
               name,
               type: "number",
            })),
            upstreams: [],
            upstreamAddresses: {},
            exactCompare: [],
            ...over,
         };
      };

      /** Build `generation` of `p`, full or extending `base` (its entry). */
      const build = async (
         p: PlannedExtract,
         generation: number,
         base?: ManifestEntry,
      ) => {
         const checked = checkExtractInstructions(
            [
               {
                  sourceEntityId: p.sourceEntityId,
                  materializedTableId: `m-${p.address}-${generation}`,
                  physicalTableName: base
                     ? base.physicalTableName
                     : `${p.address}__g${generation}`,
                  destination: "credible",
                  extract: {
                     generation,
                     ...(base
                        ? {
                             mode: "incremental" as const,
                             base: {
                                generation: base.generation!,
                                entry: base,
                             },
                          }
                        : {}),
                  },
               },
            ],
            [p],
         );
         expect(checked.problems).toEqual([]);
         const result = await buildExtracts(checked.extracts, context);
         return {
            entry: result.entries[p.sourceEntityId],
            failure: result.failures[p.sourceEntityId],
         };
      };

      it("writes a full generation that holds every value exactly, typed as the describe says", async () => {
         const p = planned();
         const { entry, failure } = await build(p, 1);
         expect(failure).toBeUndefined();
         expect(entry).toMatchObject({
            physicalTableName: `${p.address}__g1`,
            rowCount: 2,
         });
         const table = `credible.extracts.${p.address}__g1`;
         const described = await describeSql(`SELECT ${COLUMNS} FROM ${db}.t`, [
            "code",
         ]);
         const stored = await lake(`DESCRIBE ${table}`);
         expect(
            Object.fromEntries(
               stored.map((r): [string, string | undefined] => [
                  String(r.column_name),
                  String(r.column_type),
               ]),
            ),
         ).toEqual(
            Object.fromEntries(
               described.columns.map((c) => [c.name, c.duckdbType]),
            ),
         );
         const [row] = await lake(
            `SELECT ${COLUMNS.split(", ")
               .map((c) => `${c}::VARCHAR AS ${c}`)
               .join(", ")} FROM ${table} WHERE id = 1`,
         );
         expect(row).toEqual({
            id: "1",
            flag: "2",
            tu: "255",
            si: "-32768",
            mu: "16777215",
            iu: "4294967295",
            bi: "-9223372036854775808",
            bu: "18446744073709551615",
            d10_2: "12345678.91",
            d38: "1234567890123456789012345678.0123456789",
            f: "0.1",
            db: "0.1",
            b1: "true",
            yr: "2155",
            dt: "2024-02-29",
            dtm6: "2024-02-29 12:34:56.123456",
            ts6: "2024-02-29 12:34:56.654321",
            code: "Acme",
         });
      });

      it("bounds a naive timestamp watermark in UTC at the origin: an incremental generation reads the rows at or past the mark", async () => {
         const p = planned("inc", "id, ts, dtm", "inc", {
            columns: [
               { name: "id", type: "number" },
               { name: "ts", type: "timestamp" },
               { name: "dtm", type: "timestamp" },
            ],
            incremental: { watermark: "ts" },
         });
         const g1 = await build(p, 1);
         expect(g1.failure).toBeUndefined();
         await admin.query(
            `INSERT INTO ${db}.inc VALUES (3, '2026-01-02 00:00:00.500001', '2026-01-03 00:00:00')`,
         );
         // Under a server zone east of UTC, the session the read pins still
         // compares in UTC.
         const [[zone]] = (await admin.query(
            "SELECT @@GLOBAL.time_zone AS z",
         )) as unknown as [{ z: string }[]];
         await admin.query("SET GLOBAL time_zone = '+05:00'");
         try {
            const g2 = await build(p, 2, g1.entry);
            expect(g2.failure).toBeUndefined();
            const rows = await lake(
               `SELECT id::INTEGER AS id, ts::VARCHAR AS ts FROM credible.extracts.${p.address}__g1 AT (VERSION => ${g2.entry.extract!.snapshot}) ORDER BY id`,
            );
            expect(rows).toEqual([
               { id: 1, ts: "2026-01-01 00:00:00.000001" },
               // A mark with a fraction: one rounded up a second would miss 3.
               { id: 2, ts: "2026-01-02 00:00:00.5" },
               { id: 3, ts: "2026-01-02 00:00:00.500001" },
            ]);
         } finally {
            await admin.query("SET GLOBAL time_zone = ?", [zone.z]);
         }
      });

      it("fails a build whose read session reads \\ in a string literal as itself, writing nothing, before it reads", async () => {
         const p = planned("esc", "id, name", "t", {
            sql: `SELECT id, name FROM \`${db}\`.\`t\` AS base WHERE name = 'a\\\\b'`,
            // No row matches either way: a per-row check alone would pass.
            // 'a\\b' reads as a\b, and as a\\b with NO_BACKSLASH_ESCAPES.
            columns: [
               { name: "id", type: "number" },
               { name: "name", type: "string" },
            ],
         });
         const [[mode]] = (await admin.query(
            "SELECT @@GLOBAL.sql_mode AS m",
         )) as unknown as [{ m: string }[]];
         await admin.query(
            `SET GLOBAL sql_mode = '${mode.m ? `${mode.m},` : ""}NO_BACKSLASH_ESCAPES'`,
         );
         try {
            const { entry, failure } = await build(p, 1);
            expect(entry).toBeUndefined();
            // Asked before the read (dialects/mysql.ts), so it holds for a
            // read that would return no rows too.
            expect(failure?.retryable).toBe(false);
            expect(failure?.reason).toBe(
               "extract credible.esc generation 1: MySQL reads \\ in a string literal as itself on my (sql_mode NO_BACKSLASH_ESCAPES), where an extract's SQL escapes with it: clear NO_BACKSLASH_ESCAPES from the server's global sql_mode",
            );
         } finally {
            await admin.query(`SET GLOBAL sql_mode = '${mode.m}'`);
         }
      });

      it("holds a GROUP_CONCAT past MySQL's default 1024 bytes whole, as Malloy's string_agg reads it live", async () => {
         const p = planned("agg", "g", "agg", {
            // What Malloy compiles string_agg to on MySQL.
            sql: `SELECT GROUP_CONCAT(base.\`v\` ORDER BY base.\`id\` SEPARATOR ',') AS \`g\` FROM \`${db}\`.\`agg\` AS base`,
            columns: [{ name: "g", type: "string" }],
         });
         const { entry, failure } = await build(p, 1);
         expect(failure).toBeUndefined();
         expect(entry).toMatchObject({ rowCount: 1 });
         const live = Array.from(
            { length: 300 },
            (_, i) => `välue_${i + 1}`,
         ).join(",");
         expect(Buffer.byteLength(live)).toBeGreaterThan(1024);
         const [row] = await lake(
            `SELECT g FROM credible.extracts.${p.address}__g1`,
         );
         expect(row).toEqual({ g: live });
      });

      it("fails a build whose column holds MySQL's zero date, writing nothing, where the read would store NULL", async () => {
         const p = planned("zero", "id, dt", "zero");
         const { entry, failure } = await build(p, 1);
         expect(entry).toBeUndefined();
         expect(failure).toMatchObject({
            retryable: false,
            reason:
               "extract credible.zero generation 1: zero_extract.dt holds a zero date on my, a value MySQL allows outside its date range and no DuckDB date holds: clear it at the origin, or leave dt out of the query",
         });
         expect(
            await lake(
               `SELECT count(*)::INTEGER AS n FROM duckdb_tables() WHERE table_name = '${p.address}__g1'`,
            ),
         ).toEqual([{ n: 0 }]);
      });
   });
});
