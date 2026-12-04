// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB origin's build read into a DuckLake catalog, where extracts
 * land: the extract query runs on the origin, its rows are staged as JSON
 * and loaded into the DuckLake table with the described types, and every
 * value reads back as the origin holds it (a HUGEINT, a BIGINT past 2^53, a
 * DECIMAL, a nanosecond timestamp, a double, lists, a struct, NULLs). DuckLake
 * refuses a COLLATE, so a `NOCASE` origin column, declared exact, compares
 * exactly in the copy.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { describeExtractColumns, extractQueryOf } from "./describe_extract";
import { loadStagedExtractSQL, stageDuckdbExtract } from "./duckdb_build_read";

describe("a DuckDB origin's build read", () => {
   let dir: string;
   let origin: DuckDBConnection;
   let dest: DuckDBConnection;

   beforeAll(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-build-"));
      origin = new DuckDBConnection("duckdb", path.join(dir, "origin.duckdb"));
      dest = new DuckDBConnection("dest", path.join(dir, "dest.duckdb"));
      await dest.runSQL("INSTALL ducklake; LOAD ducklake;");
      await dest.runSQL(
         `ATTACH 'ducklake:${path.join(dir, "cat.ducklake")}' AS lake (DATA_PATH '${path.join(dir, "data")}/')`,
      );
      await origin.runSQL(`CREATE TABLE t (
         id BIGINT, big HUGEINT, amount DECIMAL(38,10), f DOUBLE,
         tsn TIMESTAMP_NS, tstz TIMESTAMPTZ, d DATE, ok BOOLEAN,
         tags VARCHAR[], rec STRUCT(a INTEGER, s VARCHAR), name VARCHAR COLLATE NOCASE)`);
      await origin.runSQL(`INSERT INTO t VALUES
         (9007199254740993, 170141183460469231731687303715884105727,
          1234567890123456789012345678.0123456789, 0.1,
          '2026-01-02 03:04:05.123456789', '2026-01-02 03:04:05.123456+00', '2026-01-02', true,
          ['a', 'b"c', NULL], {'a': 1, 's': 'x'}, 'ACME'),
         (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`);
   });

   afterAll(async () => {
      await origin.close();
      await dest.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("holds every value exactly in DuckLake, where a NOCASE column, declared exact, compares exactly", async () => {
      // Why a collation cannot be kept: DuckLake storage refuses one.
      await expect(
         dest.runSQL("CREATE TABLE lake.main.c (n VARCHAR COLLATE NOCASE)"),
      ).rejects.toThrow(/Collations are not supported/i);
      const runtime = new SingleConnectionRuntime({
         connection: origin,
      } as never);
      const prepared = await runtime
         .loadModel(
            `source: t is duckdb.table('main.t')
query: q is t -> { select: id, big, amount, f, tsn, tstz, d, ok, tags, rec, name }`,
         )
         .loadQueryByName("q")
         .getPreparedQuery();
      const extract = extractQueryOf(prepared);
      const described = await describeExtractColumns(origin, extract, {
         target: { queryName: "q" },
         exactCompare: ["name"],
      });
      expect(described.findings).toEqual([]);
      const file = path.join(dir, "stage.ndjson");
      const n = await stageDuckdbExtract(
         origin,
         extract.sql,
         described.columns,
         file,
      );
      expect(n).toBe(2);
      for (const statement of loadStagedExtractSQL(
         "lake.main.copy",
         described.columns,
         file,
      )) {
         await dest.runSQL(statement);
      }
      const text = (c: DuckDBConnection, table: string) =>
         c
            .runSQL(
               `SELECT id::VARCHAR AS id, big::VARCHAR AS big, amount::VARCHAR AS amount,
                  f::VARCHAR AS f, tsn::VARCHAR AS tsn, epoch_us(tstz)::VARCHAR AS tstz,
                  d::VARCHAR AS d, ok::VARCHAR AS ok, to_json(tags)::VARCHAR AS tags,
                  to_json(rec)::VARCHAR AS rec, name FROM ${table} ORDER BY id NULLS LAST`,
               { rowLimit: 100 },
            )
            .then((r) => r.rows);
      const want = await text(origin, "t");
      expect(await text(dest, "lake.main.copy")).toEqual(want);
      expect(want[0]).toMatchObject({
         id: "9007199254740993",
         big: "170141183460469231731687303715884105727",
         amount: "1234567890123456789012345678.0123456789",
         tsn: "2026-01-02 03:04:05.123456789",
      });
      const described2 = await dest.runSQL("DESCRIBE lake.main.copy", {
         rowLimit: 100,
      });
      expect(
         Object.fromEntries(
            described2.rows.map((r) => [r.column_name, r.column_type]),
         ),
      ).toEqual(
         // DuckDB spells a plain member name bare; the describe quotes every one.
         Object.fromEntries(
            described.columns.map((c) => [
               c.name,
               c.duckdbType?.replace(/"([a-z_][a-z0-9_]*)"/g, "$1"),
            ]),
         ),
      );
      const [nocase] = (
         await dest.runSQL(
            "SELECT count(*)::INTEGER AS n FROM lake.main.copy WHERE name = 'acme'",
         )
      ).rows;
      expect(nocase.n).toBe(0);
   });

   it("refuses to stage a refused column", async () => {
      await expect(
         stageDuckdbExtract(
            origin,
            "SELECT 1 AS x",
            [{ name: "x", originType: "MAP(VARCHAR, INTEGER)", strings: [] }],
            path.join(dir, "never.ndjson"),
         ),
      ).rejects.toThrow(/has no DuckDB type/);
   });
});
