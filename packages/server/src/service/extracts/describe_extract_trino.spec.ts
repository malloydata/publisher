// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's columns described on a real Trino: types from
 * `PREPARE` and `DESCRIBE OUTPUT` on the extract's own session, each mapped
 * type then created in DuckDB, which must describe it back as written; and
 * the rows the build's staged read streams, every value read exactly.
 *
 * Runs against `PUBLISHER_TEST_TRINO_URL` (its `tpch` and `memory`
 * catalogs, as the stock `trinodb/trino` image ships them).
 */

import { DuckDBInstance } from "@duckdb/node-api";
import type { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { components } from "../../api";
import { recordConnectionType } from "../connections/connection_type";
import { describeExtractColumns } from "./describe_extract";
import { trinoOriginRead } from "../materialization/run/trino_origin_read";
import { trinoRowStream } from "../materialization/run/trino_row_stream";
import {
   stagedSelect,
   stageRows,
} from "../materialization/run/staged_origin_read";
import { trinoQuery, trinoSessionOf } from "../connections/types/trino_session";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

type ApiConnection = components["schemas"]["Connection"];

const TRINO_URL = process.env.PUBLISHER_TEST_TRINO_URL;

const schema = `extract_describe_${Math.random().toString(36).slice(2, 8)}`;

const config: ApiConnection = {
   name: "tr",
   type: "trino",
   trinoConnection: {
      server: TRINO_URL,
      catalog: "memory",
      schema: "default",
      user: "publisher-test",
   },
};

/** A Malloy connection as the server resolves one: recorded with its configuration. */
const connection = recordConnectionType(
   { name: "tr", dialectName: "trino" } as unknown as Connection,
   "trino",
   { config },
);

const run = (sql: string) => trinoQuery(trinoSessionOf(config), sql);

describe.skipIf(!TRINO_URL)("extract describe on Trino", () => {
   beforeAll(async () => {
      await run(`CREATE SCHEMA memory.${schema}`);
      await run(
         `CREATE TABLE memory.${schema}.t (
            id bigint, amount decimal(38,10), r real, d double, name varchar(20), code char(3),
            ts timestamp(6), ts9 timestamp(9), tz timestamp(3) with time zone, day date, u uuid,
            tags array(varchar), item row(sku varchar, qty bigint, at timestamp(3) with time zone),
            bin varbinary, m map(varchar, integer), tm time(3), ip ipaddress)`,
      );
      await run(
         `INSERT INTO memory.${schema}.t VALUES (
            9223372036854775807, 1234567890123456789012345678.0123456789, REAL '0.1', 0.1E0, 'Acme', 'ab',
            TIMESTAMP '2026-01-02 03:04:05.123456', TIMESTAMP '2026-01-02 03:04:05.123456000',
            TIMESTAMP '2026-11-01 01:30:00.000 America/New_York', DATE '2026-01-02',
            UUID 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', ARRAY['x', 'y'],
            ROW('s-1', -9223372036854775807, TIMESTAMP '2026-01-02 03:04:05.678 Asia/Kolkata'),
            X'00ff', MAP(ARRAY['k'], ARRAY[1]), TIME '01:02:03.456', IPADDRESS '10.0.0.1')`,
      );
   });

   afterAll(async () => {
      await run(`DROP TABLE IF EXISTS memory.${schema}.t`).catch(
         () => undefined,
      );
      await run(`DROP SCHEMA IF EXISTS memory.${schema}`).catch(
         () => undefined,
      );
   });

   const columns = [
      "id",
      "amount",
      "r",
      "d",
      "name",
      "code",
      "ts",
      "ts9",
      "tz",
      "day",
      "u",
      "tags",
      "item",
      "bin",
      "m",
      "tm",
      "ip",
   ];
   const sql = `SELECT ${columns.join(", ")} FROM memory.${schema}.t`;

   it("describes each column's Trino type, and the DuckDB type that holds it", async () => {
      const d = await describeExtractColumns(
         connection,
         { sql, columns: [] },
         { target: { queryName: "q" } },
      );
      expect(
         d.columns.map((c) => [c.name, c.originType, c.duckdbType ?? null]),
      ).toEqual([
         ["id", "bigint", "BIGINT"],
         ["amount", "decimal(38,10)", "DECIMAL(38,10)"],
         ["r", "real", "FLOAT"],
         ["d", "double", "DOUBLE"],
         ["name", "varchar(20)", "VARCHAR"],
         ["code", "char(3)", null],
         ["ts", "timestamp(6)", "TIMESTAMP"],
         ["ts9", "timestamp(9)", "TIMESTAMP"],
         ["tz", "timestamp(3) with time zone", "TIMESTAMP WITH TIME ZONE"],
         ["day", "date", "DATE"],
         ["u", "uuid", "UUID"],
         ["tags", "array(varchar)", "VARCHAR[]"],
         [
            "item",
            "row(sku varchar, qty bigint, at timestamp(3) with time zone)",
            'STRUCT("sku" VARCHAR, "qty" BIGINT, "at" TIMESTAMP WITH TIME ZONE)',
         ],
         ["bin", "varbinary", null],
         ["m", "map(varchar, integer)", null],
         ["tm", "time(3)", "TIME"],
         ["ip", "ipaddress", null],
      ]);
      expect(d.findings.map((f) => [f.code, f.location.column])).toEqual([
         ["extract-collation-unacknowledged", "code"],
         ["extract-type-unmapped", "bin"],
         ["extract-type-unmapped", "m"],
         ["extract-type-unmapped", "ip"],
      ]);
      // Every mapped type is one DuckDB creates and describes back as written.
      const instance = await DuckDBInstance.create(":memory:");
      const duck = await instance.connect();
      try {
         for (const c of d.columns) {
            if (c.duckdbType === undefined) continue;
            const t = `t_${c.name}`;
            await duck.run(`CREATE TABLE ${t} (v ${c.duckdbType})`);
            const [row] = (await (
               await duck.run(`DESCRIBE ${t}`)
            ).getRowObjectsJson()) as { column_type: string }[];
            // DuckDB quotes a member name only where it must.
            expect(row.column_type.replace(/"/g, "")).toBe(
               c.duckdbType.replace(/"/g, ""),
            );
         }
      } finally {
         duck.closeSync();
         instance.closeSync();
      }
   });

   it("keeps a sum's and an average's fixed decimal scale, with no cast", async () => {
      const d = await describeExtractColumns(
         connection,
         {
            sql: "SELECT sum(totalprice) AS s, avg(totalprice) AS a, sum(orderkey) AS k, avg(orderkey) AS ak, count(*) AS n FROM tpch.tiny.orders",
            columns: [],
         },
         {},
      );
      expect(d.findings).toEqual([]);
      expect(
         d.columns.map((c) => [c.name, c.originType, c.duckdbType]),
      ).toEqual([
         ["s", "double", "DOUBLE"],
         ["a", "double", "DOUBLE"],
         ["k", "bigint", "BIGINT"],
         ["ak", "double", "DOUBLE"],
         ["n", "bigint", "BIGINT"],
      ]);
   });

   it("refuses a row whose field name Trino writes ambiguously, rather than guess its fields", async () => {
      const d = await describeExtractColumns(
         connection,
         {
            sql: `SELECT CAST(ROW('x', 1) AS ROW("a b" varchar, "c, d" integer)) AS r`,
            columns: [],
         },
         {},
      );
      expect(
         d.columns.map((c) => [c.originType, c.duckdbType ?? null]),
      ).toEqual([["row(a b varchar, c, d integer)", null]]);
      expect(d.findings.map((f) => f.code)).toEqual(["extract-type-unmapped"]);
   });

   it("refuses a row field named with quotes, which Trino writes as a quoted name", async () => {
      const d = await describeExtractColumns(
         connection,
         {
            sql: `SELECT CAST(ROW(1) AS ROW("""a""" bigint)) AS r`,
            columns: [],
         },
         {},
      );
      expect(
         d.columns.map((c) => [c.originType, c.duckdbType ?? null]),
      ).toEqual([['row("a" bigint)', null]]);
      expect(d.findings.map((f) => f.code)).toEqual(["extract-type-unmapped"]);
   });

   it("refuses text that is more than, or other than, one SELECT, and runs none of it", async () => {
      for (const text of [
         `SELECT 1; DROP TABLE memory.${schema}.t`,
         `INSERT INTO memory.${schema}.t (id) VALUES (1)`,
         `DROP TABLE memory.${schema}.t`,
      ]) {
         const d = await describeExtractColumns(
            connection,
            { sql: text, columns: [] },
            { target: { queryName: "q" } },
         );
         expect({ text, code: d.findings[0]?.code }).toEqual({
            text,
            code: "extract-origin-unreachable",
         });
      }
      const left = await run(`SELECT count(*) FROM memory.${schema}.t`);
      expect(left.rows).toEqual([["1"]]);
   });

   it("streams the staged read's rows exactly: wide integers, decimals, zoned and nanosecond timestamps, rows by name", async () => {
      const mapped = columns.filter(
         (c) => !["code", "bin", "m", "ip"].includes(c),
      );
      const plannedSql = `SELECT ${mapped.join(", ")} FROM memory.${schema}.t`;
      const d = await describeExtractColumns(
         connection,
         { sql: plannedSql, columns: [] },
         {},
      );
      const read = trinoOriginRead(
         {
            sql: plannedSql,
            queryName: "q",
            modelPath: "a.malloy",
            line: 0,
            originConnection: "tr",
         } as unknown as PlannedExtract,
         d.columns,
      );
      const staged = [
         ...d.columns.map((c) => ({ name: c.name, type: c.duckdbType! })),
         // As the staged build stages them: checks BIGINT, witnesses VARCHAR.
         ...read.checks.map((name) => ({ name, type: "BIGINT" })),
         ...Object.values(read.witnesses ?? {}).map((name) => ({
            name,
            type: "VARCHAR",
         })),
      ];
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "trino-stage-"));
      const file = path.join(dir, "rows.ndjson");
      try {
         expect(
            await stageRows(
               trinoRowStream(connection, read.wrap(plannedSql)),
               staged,
               file,
            ),
         ).toBe(1);
         const instance = await DuckDBInstance.create(":memory:");
         const duck = await instance.connect();
         try {
            const [row] = (await (
               await duck.run(
                  `SELECT id::VARCHAR id, amount::VARCHAR amount, r, d, name, ts::VARCHAR ts, ts9::VARCHAR ts9,
                     epoch_us(tz) tz, "day"::VARCHAR "day", u::VARCHAR u, tags, item.sku sku, item.qty::VARCHAR qty,
                     epoch_us(item.at) item_at, tm::VARCHAR tm, ${read.checks.map((c) => `"${c}"::INTEGER "${c}"`).join(", ")}, ${Object.values(
                        read.witnesses ?? {},
                     )
                        .map((w) => `"${w}"`)
                        .join(", ")}
                   FROM (${stagedSelect(file, staged)})`,
               )
            ).getRowObjectsJson()) as Record<string, unknown>[];
            expect(row).toEqual({
               id: "9223372036854775807",
               amount: "1234567890123456789012345678.0123456789",
               r: 0.10000000149011612,
               d: 0.1,
               name: "Acme",
               ts: "2026-01-02 03:04:05.123456",
               ts9: "2026-01-02 03:04:05.123456",
               // 01:30 EDT, the first of the two 01:30s that night.
               tz: String(Date.UTC(2026, 10, 1, 5, 30) * 1000),
               day: "2026-01-02",
               u: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
               tags: ["x", "y"],
               sku: "s-1",
               qty: "-9223372036854775807",
               item_at: String((Date.UTC(2026, 0, 1, 21, 34, 5) + 678) * 1000),
               tm: "01:02:03.456",
               // ts9 holds no digit past the microsecond.
               __publisher_sub_us_0: 1,
               __publisher_sub_us_value_0: null,
            });
         } finally {
            duck.closeSync();
            instance.closeSync();
         }
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("names the first value with a digit past the microsecond", async () => {
      const plannedSql =
         "SELECT TIMESTAMP '2026-01-02 03:04:05.123456789' AS ts9, ARRAY[TIMESTAMP '2026-01-02 03:04:05.000000001'] AS arr";
      const d = await describeExtractColumns(
         connection,
         { sql: plannedSql, columns: [] },
         {},
      );
      const read = trinoOriginRead(
         {
            sql: plannedSql,
            queryName: "q",
            modelPath: "a.malloy",
            line: 0,
            originConnection: "tr",
         } as unknown as PlannedExtract,
         d.columns,
      );
      const rows: Record<string, unknown>[] = [];
      for await (const row of trinoRowStream(
         connection,
         read.wrap(plannedSql),
      )) {
         rows.push(row);
      }
      expect(read.findings(rows[0]).map((f) => f.message)).toEqual([
         "q.ts9 holds 2026-01-02 03:04:05.123456789 on tr, a timestamp(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
         "q.arr holds 2026-01-02 03:04:05.000000001 on tr, a array(timestamp(9)) with a digit past the microsecond; the extract stores timestamps to the microsecond",
      ]);
   });
});
