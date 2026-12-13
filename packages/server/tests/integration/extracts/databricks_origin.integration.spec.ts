// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Databricks extract origin against a live workspace: the describe's type
 * and collation mapping (every Databricks type the describe maps or
 * refuses, computed columns included), the single-statement rule, and the
 * build read's exactness, its rows staged and loaded into DuckDB under
 * their described types and compared as text.
 *
 * Opt-in: set DATABRICKS_TEST_HOST, DATABRICKS_TEST_HTTP_PATH,
 * DATABRICKS_TEST_TOKEN, DATABRICKS_TEST_CATALOG and DATABRICKS_TEST_SCHEMA
 * (a scratch schema the principal may create tables in). It creates two
 * tables named `publisher_extract_probe_<random>_*` in that schema and drops
 * them at the end. DATABRICKS_TEST_RESULTS names a JSON file to write each
 * check's outcome and every mapping difference to. Nothing it prints or
 * writes carries the host, the HTTP path, the token, the catalog or the
 * schema: every error is redacted before it is thrown.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import type { Connection } from "@malloydata/malloy";
import { DatabricksConnection } from "@malloydata/db-databricks";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { recordConnectionType } from "../../../src/service/connection_type";
import { streamDatabricksRows } from "../../../src/service/extracts/databricks_build_session";
import {
   describeExtractColumns,
   type ExtractDescription,
} from "../../../src/service/extracts/describe_extract";
import {
   stagedSelect,
   stageRows,
} from "../../../src/service/extracts/staged_origin_read";
import { databricksExactSelect } from "../../../src/service/materialization/run/databricks_origin_read";

setDefaultTimeout(600_000);

const env = {
   host: process.env.DATABRICKS_TEST_HOST,
   path: process.env.DATABRICKS_TEST_HTTP_PATH,
   token: process.env.DATABRICKS_TEST_TOKEN,
   catalog: process.env.DATABRICKS_TEST_CATALOG,
   schema: process.env.DATABRICKS_TEST_SCHEMA,
};
const live = Object.values(env).every((v) => v !== undefined && v !== "");
const resultsFile = process.env.DATABRICKS_TEST_RESULTS;

/** `text` with every configured identifier and credential replaced. */
function redact(text: string): string {
   let out = text;
   for (const [key, value] of Object.entries(env)) {
      if (value) out = out.split(value).join(`<${key}>`);
   }
   return out;
}

/** `work`, its failure rethrown redacted. */
async function safe<T>(work: () => Promise<T>): Promise<T> {
   try {
      return await work();
   } catch (error) {
      throw new Error(
         redact(error instanceof Error ? error.message : String(error)),
      );
   }
}

interface Outcome {
   check: string;
   passed: boolean;
   differences?: unknown;
   error?: string;
}
const outcomes: Outcome[] = [];

/** Record `check`'s outcome for the results file, then assert it. */
function record(check: string, expected: unknown, observed: unknown): void {
   const passed = Bun.deepEquals(observed, expected);
   outcomes.push({
      check,
      passed,
      ...(passed
         ? {}
         : {
              differences: JSON.parse(
                 redact(JSON.stringify({ expected, observed })),
              ),
           }),
   });
   expect(observed).toEqual(expected);
}

/** Each column's stored type, or `refused (<code>)`, and each text leaf's comparison. */
function mapping(d: ExtractDescription): Record<string, string> {
   const out: Record<string, string> = {};
   for (const c of d.columns) {
      const finding = d.findings.find(
         (f) =>
            f.location.column === c.name ||
            f.location.column?.startsWith(`${c.name}.`) ||
            f.location.column?.startsWith(`${c.name}[`),
      );
      out[c.name] = c.duckdbType ?? `refused (${finding?.code ?? "?"})`;
      for (const s of c.strings) out[`${s.path} compares`] = s.comparison.kind;
   }
   return out;
}

describe.skipIf(!live)("a Databricks extract origin, live", () => {
   const token = Math.random().toString(36).slice(2, 8);
   // Read even when skipped, so an unset part reads as empty.
   const q = (name: string | undefined) =>
      `\`${(name ?? "").replace(/`/g, "``")}\``;
   const table = (suffix: string) =>
      `${q(env.catalog!)}.${q(env.schema!)}.${q(`publisher_extract_probe_${token}_${suffix}`)}`;
   const core = table("core");
   const collated = table("collated");
   let connection: Connection;
   const run = (sql: string) => safe(() => connection.runSQL(sql));

   beforeAll(async () => {
      connection = recordConnectionType(
         new DatabricksConnection("dbx", {
            host: env.host!,
            path: env.path!,
            token: env.token!,
         }),
         "databricks",
      );
      await run(
         `CREATE TABLE ${core} (ti TINYINT, si SMALLINT, i INT, bi BIGINT, f FLOAT, d DOUBLE, b BOOLEAN, dt DATE, ts TIMESTAMP, tsn TIMESTAMP_NTZ, dec DECIMAL(38,10), dec0 DECIMAL(38,0), s STRING, vc VARCHAR(10), ch CHAR(4), bin BINARY, arr ARRAY<BIGINT>, st STRUCT<a: DECIMAL(20,5), t: TIMESTAMP>, m MAP<STRING, INT>, iv INTERVAL DAY TO SECOND)`,
      );
      await run(
         `INSERT INTO ${core} VALUES ` +
            `(127, 32767, 1, 9223372036854775807, CAST(0.1 AS FLOAT), CAST('NaN' AS DOUBLE), true, DATE'0001-01-01', TIMESTAMP'2024-02-29 23:59:59.123456', TIMESTAMP_NTZ'9999-12-31 23:59:59.999999', 1234567890123456789012345678.0123456789, 99999999999999999999999999999999999999, 'Ünïcode ✓', 'ab', 'ab', X'00FF', ARRAY(9223372036854775807, -9223372036854775808), named_struct('a', 123456789012345.12345, 't', TIMESTAMP'1970-01-01 00:00:00.000001'), map('k', 1), INTERVAL '1' DAY), ` +
            `(-128, -32768, 2, -9223372036854775808, CAST('Infinity' AS FLOAT), CAST('-Infinity' AS DOUBLE), false, DATE'9999-12-31', TIMESTAMP'0001-01-01 00:00:00.000001', TIMESTAMP_NTZ'1970-01-01 00:00:00', -0.0000000001, -1, '', '', '', X'', ARRAY(), named_struct('a', -0.00001, 't', CAST(NULL AS TIMESTAMP)), map(), INTERVAL '0' SECOND), ` +
            `(NULL, NULL, 3, NULL, NULL, 0.1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`,
      );
      await run(
         `CREATE TABLE ${collated} (lc STRING COLLATE UTF8_LCASE, uni STRING COLLATE UNICODE, ciai STRING COLLATE UNICODE_CI_AI, rt STRING COLLATE UTF8_BINARY_RTRIM, nested STRUCT<n: STRING COLLATE UTF8_LCASE>, v VARIANT)`,
      );
   });

   afterAll(async () => {
      for (const t of [core, collated]) {
         await run(`DROP TABLE IF EXISTS ${t}`).catch((error: unknown) =>
            outcomes.push({
               check: "cleanup",
               passed: false,
               error: String(error),
            }),
         );
      }
      await (connection as DatabricksConnection | undefined)?.close();
      if (resultsFile) {
         fs.mkdirSync(path.dirname(resultsFile), { recursive: true });
         fs.writeFileSync(
            resultsFile,
            redact(JSON.stringify({ outcomes }, null, 2)),
         );
      }
   });

   const describeSql = (sql: string, exact: readonly string[] = []) =>
      safe(() =>
         describeExtractColumns(
            connection,
            { sql, columns: [] },
            {
               target: { queryName: "probe" },
               exactCompare: exact,
               timeoutMs: 120_000,
            },
         ),
      );

   it("maps every column type as the describe says", async () => {
      const d = await describeSql(`SELECT * FROM ${core}`, ["ch"]);
      record(
         "core types",
         {
            ti: "TINYINT",
            si: "SMALLINT",
            i: "INTEGER",
            bi: "BIGINT",
            f: "FLOAT",
            d: "DOUBLE",
            b: "BOOLEAN",
            dt: "DATE",
            ts: "TIMESTAMP",
            tsn: "TIMESTAMP",
            dec: "DECIMAL(38,10)",
            dec0: "DECIMAL(38,0)",
            s: "VARCHAR",
            "s compares": "bytewise",
            vc: "VARCHAR",
            "vc compares": "bytewise",
            ch: "VARCHAR",
            "ch compares": "equality",
            bin: "refused (extract-type-unmapped)",
            arr: "BIGINT[]",
            st: 'STRUCT("a" DECIMAL(20,5), "t" TIMESTAMP)',
            m: "refused (extract-type-unmapped)",
            iv: "refused (extract-type-unmapped)",
         },
         mapping(d),
      );
   });

   it("reads each collation from the type, a nested one and a variant included", async () => {
      const d = await describeSql(`SELECT * FROM ${collated}`, [
         "lc",
         "ciai",
         "rt",
         "nested",
      ]);
      record(
         "collations",
         {
            lc: "VARCHAR",
            "lc compares": "equality",
            uni: "VARCHAR",
            "uni compares": "order",
            ciai: "VARCHAR",
            "ciai compares": "equality",
            rt: "VARCHAR",
            "rt compares": "equality",
            nested: 'STRUCT("n" VARCHAR)',
            "nested.n compares": "equality",
            v: "refused (extract-type-unmapped)",
         },
         mapping(d),
      );
   });

   it("carries a collation and a fixed decimal through computed columns", async () => {
      const d = await describeSql(
         `SELECT sum(dec) AS total, avg(dec0) AS mean, upper(lc) AS shouted, count(*) AS n, NULL AS nothing FROM ${core} CROSS JOIN ${collated} GROUP BY lc`,
         ["shouted"],
      );
      const m = mapping(d);
      record(
         "computed",
         {
            totalIsDecimal: /^DECIMAL\(\d+,10\)$/.test(m.total ?? ""),
            meanIsDecimal: /^DECIMAL\(\d+,\d+\)$/.test(m.mean ?? ""),
            shouted: "VARCHAR",
            "shouted compares": "equality",
            n: "BIGINT",
            nothing: "refused (extract-type-unmapped)",
         },
         {
            totalIsDecimal: /^DECIMAL\(\d+,10\)$/.test(m.total ?? ""),
            meanIsDecimal: /^DECIMAL\(\d+,\d+\)$/.test(m.mean ?? ""),
            shouted: m.shouted,
            "shouted compares": m["shouted compares"],
            n: m.n,
            nothing: m.nothing,
         },
      );
      outcomes.push({
         check: "computed (observed)",
         passed: true,
         differences: m,
      });
   });

   it("describes one statement only, and runs none of it", async () => {
      const d = await describeSql(`SELECT 1 AS one; DROP TABLE ${core}`);
      const still = await run(`SELECT count(*) AS n FROM ${core}`);
      record(
         "single statement",
         {
            finding: "extract-origin-unreachable",
            rows: 3,
         },
         {
            finding: d.findings[0]?.code,
            rows: Number((still.rows[0] as { n: unknown }).n),
         },
      );
   });

   it("reads every value exactly into its described type", async () => {
      const sql = `SELECT ti, si, i, bi, f, d, b, dt, ts, tsn, dec, dec0, s, vc, arr, st FROM ${core}`;
      const d = await describeSql(sql);
      const columns = d.columns.map((c) => ({
         name: c.name,
         type: c.duckdbType!,
      }));
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dbx-live-"));
      const file = path.join(dir, "rows.ndjson");
      try {
         await safe(() =>
            stageRows(
               streamDatabricksRows(
                  {
                     host: env.host!,
                     path: env.path!,
                     token: env.token!,
                  },
                  databricksExactSelect(sql, d.columns),
               ),
               columns,
               file,
            ),
         );
         const instance = await DuckDBInstance.create(":memory:");
         const duck = await instance.connect();
         try {
            const rows = (
               await duck.runAndReadAll(
                  `SELECT ${columns.map((c) => `"${c.name}"::VARCHAR AS "${c.name}"`).join(", ")} FROM (${stagedSelect(file, columns)}) ORDER BY i`,
               )
            ).getRowObjectsJson();
            record(
               "exact values",
               [
                  {
                     ti: "127",
                     si: "32767",
                     i: "1",
                     bi: "9223372036854775807",
                     f: "0.1",
                     d: "nan",
                     b: "true",
                     dt: "0001-01-01",
                     ts: "2024-02-29 23:59:59.123456",
                     tsn: "9999-12-31 23:59:59.999999",
                     dec: "1234567890123456789012345678.0123456789",
                     dec0: "99999999999999999999999999999999999999",
                     s: "Ünïcode ✓",
                     vc: "ab",
                     arr: "[9223372036854775807, -9223372036854775808]",
                     st: "{'a': 123456789012345.12345, 't': '1970-01-01 00:00:00.000001'}",
                  },
                  {
                     ti: "-128",
                     si: "-32768",
                     i: "2",
                     bi: "-9223372036854775808",
                     f: "inf",
                     d: "-inf",
                     b: "false",
                     dt: "9999-12-31",
                     ts: "0001-01-01 00:00:00.000001",
                     tsn: "1970-01-01 00:00:00",
                     dec: "-0.0000000001",
                     dec0: "-1",
                     s: "",
                     vc: "",
                     arr: "[]",
                     st: "{'a': -0.00001, 't': NULL}",
                  },
                  {
                     ti: null,
                     si: null,
                     i: "3",
                     bi: null,
                     f: null,
                     d: "0.1",
                     b: null,
                     dt: null,
                     ts: null,
                     tsn: null,
                     dec: null,
                     dec0: null,
                     s: null,
                     vc: null,
                     arr: null,
                     st: null,
                  },
               ],
               rows,
            );
         } finally {
            duck.closeSync();
            instance.closeSync();
         }
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
