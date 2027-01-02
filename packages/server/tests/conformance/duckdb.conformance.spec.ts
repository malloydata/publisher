// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * The DuckDB row of the capability table (`domain/dialect.ts`), observed on
 * the engine Publisher embeds: each test runs what the capability promises,
 * through the statements Publisher sends where they exist, and asserts the
 * observation matches `CAPABILITIES.duckdb`. A test name here is a probe
 * reference in `test_helpers/dialect_evidence.ts`; renaming one fails
 * `dialect_evidence.spec.ts`. In-process, so it runs everywhere.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   CAPABILITIES,
   isBinary64Type,
} from "../../src/service/materialization/domain/dialect";
import {
   applyDeltaScript,
   deltaStatements,
   probeTargetColumns,
   renderSqlBound,
} from "../../src/service/materialization/run/incremental_apply";
import { DUCKDB_COLLATION } from "../../src/service/materialization/serve/collation/duckdb";
import { catalogIO } from "../../src/service/materialization/serve/collation/catalog_io";
import {
   ownedTableProbeSql,
   tableCommentSql,
   transactionalSwapSql,
} from "../../src/service/materialization/run/warehouse_sql";
import { sqlOf } from "../../src/service/materialization/run/sql";

import { readTargetContainer } from "../../src/service/materialization/run/target_container_read";

const relationProbeSql = (segments: string[], dialect: string) =>
   sqlOf(dialect).relationProbe(segments, dialect);

const CAN = CAPABILITIES.duckdb;

describe("DuckDB conformance", () => {
   // Files of its own, not `:memory:`: in-memory instances can be shared
   // within a process, and a setting made here must not reach another spec.
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "duckdb-conformance-"));
   let duck: DuckDBConnection;
   const runner = (sql: string) => duck.runSQL(sql);
   async function rows(sql: string): Promise<Record<string, unknown>[]> {
      return (await duck.runSQL(sql)).rows as Record<string, unknown>[];
   }
   async function attempt(sql: string): Promise<string | undefined> {
      try {
         await duck.runSQL(sql);
         return undefined;
      } catch (err) {
         return err instanceof Error ? err.message : String(err);
      }
   }
   async function exists(name: string): Promise<boolean> {
      const [row] = await rows(
         `SELECT count(*)::INT AS n FROM duckdb_tables() WHERE table_name = '${name}'`,
      );
      return row?.["n"] === 1;
   }

   beforeAll(() => {
      duck = new DuckDBConnection(
         "conformance",
         path.join(dir, "conformance.duckdb"),
      );
   });
   afterAll(async () => {
      await duck?.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("transactionalSwap: the swap's drop and rename roll back together", async () => {
      await duck.runSQL(`CREATE TABLE phys AS SELECT 1 AS v`);
      await duck.runSQL(`CREATE TABLE stage AS SELECT 2 AS v`);
      // Publisher's swap text, failing at its rename after the drop ran.
      const failing = transactionalSwapSql("duckdb", {
         quotedPhysical: `"phys"`,
         quotedStaging: `"no_such_stage"`,
         renameTarget: `"phys"`,
      });
      expect(await attempt(failing.sql)).toBeDefined();
      await duck.runSQL(failing.rollback!);
      const keptOnFailure = await exists("phys");
      const swap = transactionalSwapSql("duckdb", {
         quotedPhysical: `"phys"`,
         quotedStaging: `"stage"`,
         renameTarget: `"phys"`,
      });
      await duck.runSQL(swap.sql);
      expect(await rows(`SELECT v FROM phys`)).toEqual([{ v: 2 }]);
      expect(await exists("stage")).toBe(false);
      expect(keptOnFailure).toBe(CAN.transactionalSwap);
   });

   it("incrementalSourceRange: a bounded range over every watermark type's literal", async () => {
      await duck.runSQL(
         `CREATE TABLE r (d DATE, ts TIMESTAMP, tz TIMESTAMPTZ, n DECIMAL(10,2), s TEXT)`,
      );
      await duck.runSQL(`INSERT INTO r VALUES
         ('2024-01-01', '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', 1, 'a'),
         ('2024-01-02', '2024-01-02 12:00:00', '2024-01-02 12:00:00+00', 2, 'b'),
         ('2024-01-03', '2024-01-03 00:00:00', '2024-01-03 00:00:00+00', 3, 'c')`);
      const counts: Record<string, unknown> = {};
      for (const [column, malloyType, start, end] of [
         ["d", "date", "2024-01-02", "2024-01-03"],
         ["ts", "timestamp", "2024-01-02T00:00:00", "2024-01-03T00:00:00"],
         ["tz", "timestamp", "2024-01-02T00:00:00Z", "2024-01-03T00:00:00Z"],
         ["n", "number", "2", "3"],
         ["s", "string", "b", "c"],
      ] as const) {
         const lo = renderSqlBound({ malloyType, value: start }, "duckdb");
         const hi = renderSqlBound({ malloyType, value: end }, "duckdb");
         const [row] = await rows(
            `SELECT count(*)::INT AS n FROM r WHERE ${column} >= ${lo} AND ${column} < ${hi}`,
         );
         counts[column] = row?.["n"];
      }
      expect(counts).toEqual({ d: 1, ts: 1, tz: 1, n: 1, s: 1 });
      expect(CAN.incrementalSourceRange).toBe(true);
   });

   it("incrementalTargetDml: a delete and insert apply in one transaction and roll back together", async () => {
      await duck.runSQL(`CREATE TABLE d (w INT, v TEXT)`);
      await duck.runSQL(`INSERT INTO d VALUES (1, 'old'), (5, 'old')`);
      const delta = (deltaSQL: string) =>
         deltaStatements({
            dialect: "duckdb",
            quotedTablePath: `"d"`,
            deltaSQL,
            columns: ["w", "v"],
            mergeKeys: [],
            watermarkName: "w",
            start: { malloyType: "number", value: "4" },
            end: { malloyType: "number", value: "10" },
         });
      const failed = await applyDeltaScript(
         runner,
         "duckdb",
         delta(`SELECT 5 AS w, error('boom')::TEXT AS v`),
      ).then(
         () => false,
         () => true,
      );
      const afterFailure = await rows(`SELECT w, v FROM d ORDER BY w`);
      await applyDeltaScript(
         runner,
         "duckdb",
         delta(`SELECT 6 AS w, 'new' AS v`),
      );
      const applied = await rows(`SELECT w, v FROM d ORDER BY w`);
      expect(failed).toBe(true);
      expect(afterFailure).toEqual([
         { w: 1, v: "old" },
         { w: 5, v: "old" },
      ]);
      expect(applied).toEqual([
         { w: 1, v: "old" },
         { w: 6, v: "new" },
      ]);
      expect(CAN.incrementalTargetDml).toBe(true);
   });

   it("merge: MERGE INTO updates and inserts", async () => {
      await duck.runSQL(`CREATE TABLE m (k INT, v TEXT)`);
      await duck.runSQL(`INSERT INTO m VALUES (1, 'a')`);
      const statements = (deltaSQL: string) =>
         deltaStatements({
            dialect: "duckdb",
            quotedTablePath: `"m"`,
            deltaSQL,
            columns: ["k", "v"],
            mergeKeys: ["k"],
            watermarkName: "k",
            start: { malloyType: "number", value: "0" },
            end: { malloyType: "number", value: "9" },
         });
      await applyDeltaScript(
         runner,
         "duckdb",
         statements(`SELECT * FROM (VALUES (1, 'b'), (2, 'c')) AS d(k, v)`),
      );
      const merged = [
         { k: 1, v: "b" },
         { k: 2, v: "c" },
      ];
      expect(await rows(`SELECT k, v FROM m ORDER BY k`)).toEqual(merged);
      // A NULL merge key fails the merge, and nothing is written.
      await expect(
         applyDeltaScript(
            runner,
            "duckdb",
            statements(
               `SELECT * FROM (VALUES (3, 'd'), (NULL, 'm')) AS d(k, v)`,
            ),
         ),
      ).rejects.toThrow("__merge_key_null");
      expect(await rows(`SELECT k, v FROM m ORDER BY k`)).toEqual(merged);
      expect(CAN.merge).toBe(true);
   });

   it("relationProbe: a table's comment reads back through the relation probe", async () => {
      await duck.runSQL(`CREATE TABLE c AS SELECT 1 AS v`);
      await duck.runSQL(tableCommentSql(["c"], "it's marked", "duckdb"));
      expect(await rows(relationProbeSql(["c"], "duckdb"))).toEqual([
         expect.objectContaining({ kind: "TABLE", comment: "it's marked" }),
      ]);
      expect(await rows(relationProbeSql(["nope"], "duckdb"))).toEqual([]);
      expect(CAN.relationProbe).toBe(true);
   });

   it("tableOwnership: the ownership mark's comment reads back with its location", async () => {
      await duck.runSQL(`CREATE TABLE o AS SELECT 1 AS v`);
      await duck.runSQL(tableCommentSql(["o"], "owner=e/p", "duckdb"));
      expect(await rows(ownedTableProbeSql(["o"], "duckdb"))).toEqual([
         expect.objectContaining({
            kind: "TABLE",
            comment: "owner=e/p",
            location_schema: "main",
            location_name: "o",
         }),
      ]);
      expect(CAN.tableOwnership).toBe(true);
   });

   it("nestedColumns: a stored list and struct read back as built", async () => {
      await duck.runSQL(
         `CREATE TABLE n AS SELECT [1, 2] AS l, {'a': 1, 'b': 'x'} AS s, [{'a': 1}] AS ls`,
      );
      expect(await rows(`SELECT l, s, ls FROM n`)).toEqual([
         { l: [1, 2], s: { a: 1, b: "x" }, ls: [{ a: 1 }] },
      ]);
      expect(CAN.nestedColumns).toBe(true);
   });

   it("driverKeepsBigIntegers: a BIGINT past 2^53 keeps every digit", async () => {
      const [row] = await rows(
         `SELECT 9007199254740993::BIGINT AS a, 9223372036854775807::BIGINT AS b`,
      );
      expect(String(row?.["a"])).toBe("9007199254740993");
      expect(String(row?.["b"])).toBe("9223372036854775807");
      expect(CAN.driverKeepsBigIntegers).toBe(true);
   });

   it("caseBlindColumnNames: a table renames a column named like another but for case", async () => {
      // A table cannot hold both names: DuckDB keeps the second as `a_1`,
      // so reading `a` reads the first column's value.
      await duck.runSQL(
         `CREATE TABLE cb AS SELECT 'upper' AS "A", 'lower' AS a`,
      );
      expect(await rows(`SELECT a AS got FROM cb`)).toEqual([{ got: "upper" }]);
      expect(CAN.caseBlindColumnNames).toBe(true);
      expect(CAN.renamesCaseFoldedColumn).toBe(true);
   });

   it("castsToIntegerType: CAST AS BIGINT", async () => {
      const [row] = await rows(`SELECT CAST(41.9 AS BIGINT) AS i`);
      expect(String(row?.["i"])).toBe("42");
      expect(CAN.castsToIntegerType).toBe(true);
   });

   it("bigIntegerSumType: a sum of BIGINTs fits DECIMAL(38,0), and casts back to HUGEINT with every digit", async () => {
      const [row] = await rows(
         `SELECT typeof(sum(v)) AS t, sum(v)::${CAN.bigIntegerSumType}::${CAN.bigIntegerSumCast}::VARCHAR AS s FROM (VALUES (9223372036854775807::BIGINT), (9223372036854775807::BIGINT)) AS x(v)`,
      );
      expect(row).toEqual({ t: "HUGEINT", s: "18446744073709551614" });
      const widest = "9".repeat(38);
      const [wide] = await rows(
         `SELECT '${widest}'::${CAN.bigIntegerSumType}::${CAN.bigIntegerSumCast}::VARCHAR AS s`,
      );
      expect(wide?.["s"]).toBe(widest);
   });

   it("foldsTableNameCase: a quoted name resolves case-insensitively", async () => {
      await duck.runSQL(`CREATE TABLE "Folded" AS SELECT 1 AS v`);
      const found = await attempt(`SELECT v FROM "FOLDED"`);
      expect(found === undefined).toBe(CAN.foldsTableNameCase);
   });

   it("decodedTablePath: a bare and a quoted path find the table's columns through the target probe", async () => {
      // A table's path as DuckDB resolves it: bare, in a schema, in a catalog's
      // default schema, or catalog, schema and name.
      await duck.runSQL(`CREATE TABLE "MiXed" AS SELECT 1 AS a, 2 AS "B"`);
      await duck.runSQL(`CREATE TABLE plain AS SELECT 1 AS v`);
      await duck.runSQL(`CREATE SCHEMA IF NOT EXISTS probe_s`);
      await duck.runSQL(`CREATE TABLE probe_s.inner_t AS SELECT 1 AS w`);
      const names = async (p: string) =>
         (await probeTargetColumns(runner, "duckdb", p)).columns;
      expect({
         bare: await names("plain"),
         schema: await names("probe_s.inner_t"),
         missing: await names("probe_s.plain"),
      }).toEqual({ bare: ["v"], schema: ["w"], missing: [] });
      const quoted = await probeTargetColumns(
         runner,
         "duckdb",
         `conformance."MiXed"`,
      );
      const bare = await probeTargetColumns(
         runner,
         "duckdb",
         `conformance.main.plain`,
      );
      const found = quoted.columns.length === 2 && bare.columns.length === 1;
      expect({ quoted, bare }).toEqual({
         quoted: {
            columns: ["a", "B"],
            types: new Map([
               ["a", "INTEGER"],
               ["B", "INTEGER"],
            ]),
         },
         bare: { columns: ["v"], types: new Map([["v", "INTEGER"]]) },
      });
      expect(found).toBe(CAN.decodedTablePath);
   });

   it("containerCatalog: duckdb_schemas() finds a schema, case-blind, and an attached database, and not a missing one", async () => {
      await duck.runSQL(`CREATE SCHEMA IF NOT EXISTS "Reports"`);
      const read = (c: string) => readTargetContainer(duck, c);
      expect({
         schema: await read("reports"),
         database: await read("conformance"),
         qualified: await read("conformance.Reports"),
         missing: await read("no_such_schema"),
      }).toEqual({
         schema: { found: true },
         database: { found: true },
         qualified: { found: true },
         missing: { notFound: true },
      });
      expect(CAN.containerCatalog).toBe("duckdb_schemas");
   });

   it("utcSessions: the session's TimeZone is UTC", async () => {
      const [row] = await rows(`SELECT current_setting('TimeZone') AS tz`);
      expect(row?.["tz"] === "UTC").toBe(CAN.utcSessions);
   });

   it("leafBudget: an identifier of the budget plus the build's suffix is kept whole", async () => {
      const name = "y".repeat(CAN.leafBudget + 13);
      await duck.runSQL(`CREATE TABLE "${name}" AS SELECT 1 AS v`);
      const [row] = await rows(
         `SELECT max(length(table_name))::INT AS n FROM duckdb_tables() WHERE table_name LIKE 'yyyy%'`,
      );
      expect(row?.["n"]).toBe(CAN.leafBudget + 13);
   });

   it("stringCollation: comparisons are byte-exact unless default_collation is set", async () => {
      const byteExact = await rows(`SELECT 'a' = 'A' AS eq, 'a' < 'B' AS lt`);
      const other = new DuckDBConnection(
         "collated",
         path.join(dir, "collated.duckdb"),
      );
      try {
         await other.runSQL(`SET default_collation = 'nocase'`);
         const collated = (
            await other.runSQL(`SELECT 'a' = 'A' AS eq, 'a' < 'B' AS lt`)
         ).rows;
         expect(byteExact).toEqual([{ eq: false, lt: false }]);
         expect(collated).toEqual([{ eq: true, lt: true }]);
      } finally {
         await other.close();
      }
      expect(CAN.stringCollation).toBe("instance");
   });

   it("binary64Types: DOUBLE and FLOAT8 are binary64 with NaN equal to itself and above all", async () => {
      await duck.runSQL(
         `CREATE TABLE f (a DOUBLE, b FLOAT8, c REAL, d FLOAT4)`,
      );
      const types = await rows(
         `SELECT column_name AS name, data_type AS type FROM duckdb_columns() WHERE table_name = 'f' ORDER BY column_index`,
      );
      expect(
         Object.fromEntries(
            types.map((r) => [
               r["name"],
               isBinary64Type("duckdb", r["type"] as string),
            ]),
         ),
      ).toEqual({ a: true, b: true, c: false, d: false });
      // The catalog spells FLOAT8 as DOUBLE; FLOAT8 is listed for a native
      // type an author writes.
      expect(isBinary64Type("duckdb", "float8")).toBe(true);
      const [nan] = await rows(
         `SELECT 'NaN'::DOUBLE = 'NaN'::DOUBLE AS eq, 'NaN'::DOUBLE > 'Infinity'::DOUBLE AS above, 0.1::DOUBLE = 0.1 AS exact`,
      );
      expect(nan).toEqual({ eq: true, above: true, exact: true });
   });

   it("mixedBigintKeys: HUGEINT = UHUGEINT compares as DOUBLE, every other integer pair in an integer type", async () => {
      const ints = [
         "TINYINT",
         "SMALLINT",
         "INTEGER",
         "BIGINT",
         "HUGEINT",
         "UTINYINT",
         "USMALLINT",
         "UINTEGER",
         "UBIGINT",
         "UHUGEINT",
      ];
      const inexact: string[] = [];
      for (const a of ints) {
         for (const b of ints.slice(ints.indexOf(a) + 1)) {
            const [row] = await rows(
               `SELECT typeof(coalesce(1::${a}, 1::${b})) AS t`,
            );
            if (!/INT/.test(String(row?.["t"]))) inexact.push(`${a}/${b}`);
         }
      }
      expect(inexact).toEqual(["HUGEINT/UHUGEINT"]);
      const [pair] = await rows(
         `SELECT 9007199254740993::HUGEINT = 9007199254740992::UHUGEINT AS eq`,
      );
      expect(pair).toEqual({ eq: true });
      expect(CAN.mixedBigintKeys).toBe(true);
   });

   it("the collation reader reads the instance: binary until a COLLATE or a default_collation", async () => {
      const other = new DuckDBConnection(
         "reader",
         path.join(dir, "reader.duckdb"),
      );
      try {
         const io = catalogIO(other as never);
         await other.runSQL(`CREATE TABLE plain (s VARCHAR)`);
         expect(
            await DUCKDB_COLLATION.sourceColumns(
               io,
               "SELECT 'a' AS probe_value",
            ),
         ).toBe("binary");
         expect(await DUCKDB_COLLATION.storedTable(io, "plain")).toBe("binary");
         expect(
            await DUCKDB_COLLATION.sourceColumns(
               io,
               "SELECT 'a' COLLATE NOCASE AS probe_value",
            ),
         ).toBe("unknown");
         await other.runSQL(`CREATE TABLE ci (s VARCHAR COLLATE NOCASE)`);
         expect(await DUCKDB_COLLATION.storedTable(io, "ci")).toBe("unknown");
         expect(await DUCKDB_COLLATION.storedTable(io, "plain")).toBe("binary");
         expect(
            await DUCKDB_COLLATION.sourceColumns(
               io,
               "SELECT 'a' AS probe_value",
            ),
         ).toBe("unknown");
         await other.runSQL(`SET default_collation = 'nocase'`);
         expect(await DUCKDB_COLLATION.storedTable(io, "plain")).toBe(
            "unknown",
         );
      } finally {
         await other.close();
      }
   });
});
