// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Snowflake extract against a real account, describe to build: one
 * scratch table (its NUMBER(38,0) past 2^53 and at its maximum, its
 * timestamps at years 1 and 9999) compiled through Malloy, described
 * (`describeExtractColumns`), and built through DuckDB's `snowflake`
 * passthrough into a DuckLake destination on local files
 * (`buildExtracts`), its stored values and types compared with what the
 * table holds.
 *
 * Skipped unless `SNOWFLAKE_TEST_ACCOUNT`, `_USER`, `_PASSWORD`,
 * `_WAREHOUSE`, `_DATABASE` and `_SCHEMA` are set and
 * `SNOWFLAKE_TEST_CREATE_TABLES=1`; `SNOWFLAKE_TEST_ROLE` is used when set.
 * It creates one table, `PUBLISHER_EXTRACT_READ_<ms>`, in that schema, and
 * drops it after; the lake is a temporary directory, removed after.
 *
 * `SNOWFLAKE_LIVE_RESULTS` names a JSON file the run writes: each test's
 * pass or fail, its error with every `SNOWFLAKE_TEST_*` value redacted, and
 * each column whose stored type differs from the describe's.
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { writeFileSync } from "node:fs";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import {
   describeExtractColumns,
   extractQueryOf,
} from "../../extracts/describe_extract";
import { buildSnowflakeConnection } from "../../snowflake_connection";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { ManifestEntry } from "../domain/types";
import { buildExtracts, type ExtractBuildContext } from "./extract_build";

const env = (name: string) => process.env[`SNOWFLAKE_TEST_${name}`];
const REQUIRED = [
   "ACCOUNT",
   "USER",
   "PASSWORD",
   "WAREHOUSE",
   "DATABASE",
   "SCHEMA",
] as const;
const MISSING = [
   ...REQUIRED.filter((n) => !env(n)),
   ...(env("CREATE_TABLES") === "1" ? [] : ["CREATE_TABLES=1"]),
].map((n) => `SNOWFLAKE_TEST_${n}`);
const LIVE = MISSING.length === 0;
const RESULTS = process.env.SNOWFLAKE_LIVE_RESULTS;

/** `text` with every `SNOWFLAKE_TEST_*` value, and the account's locator, redacted. */
function redact(text: string): string {
   const secrets = Object.entries(process.env)
      .filter(([k, v]) => k.startsWith("SNOWFLAKE_TEST_") && v && v.length > 2)
      .flatMap(([k, v]) => [
         [k, v!],
         ...(k === "SNOWFLAKE_TEST_ACCOUNT" ? [[k, v!.split(/[.-]/)[0]]] : []),
      ])
      .filter(([, v]) => v.length > 2 && v !== "1")
      .sort((a, b) => b[1].length - a[1].length);
   let out = text;
   for (const [k, v] of secrets) {
      const escaped = v.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      out = out.replace(new RegExp(escaped, "gi"), `<${k}>`);
   }
   return out;
}

const results: { test: string; status: "pass" | "fail"; error?: string }[] = [];
const typeDiffs: { column: string; described?: string; stored?: string }[] = [];

/** `fn`, its outcome recorded for the results file. */
function recorded(name: string, fn: () => Promise<void>) {
   return async () => {
      try {
         await fn();
         results.push({ test: name, status: "pass" });
      } catch (error) {
         results.push({
            test: name,
            status: "fail",
            error: redact(
               error instanceof Error
                  ? `${error.message}\n${error.stack ?? ""}`
                  : String(error),
            ),
         });
         throw error;
      }
   };
}

afterAll(() => {
   if (!RESULTS) return;
   const body = LIVE
      ? { ran: true, results, typeDiffs }
      : { ran: false, skipped: `not set: ${MISSING.join(", ")}` };
   writeFileSync(RESULTS, redact(JSON.stringify(body, null, 2)) + "\n");
});

const TABLE = `PUBLISHER_EXTRACT_READ_${Date.now()}`;

/** Epoch microseconds of a UTC wall clock (any year: `Date.UTC` reads 0-99 as 1900-1999). */
function us(y: number, mo: number, d: number, h = 0, mi = 0, s = 0, u = 0) {
   const t = new Date(0);
   t.setUTCFullYear(y, mo - 1, d);
   t.setUTCHours(h, mi, s, 0);
   return BigInt(t.getTime()) * 1000n + BigInt(u);
}

describe.skipIf(!LIVE)(
   "a Snowflake extract, described and built against a live account (creates and drops one table)",
   () => {
      const quote = (n: string) => `"${n.replace(/"/g, '""')}"`;
      const fqn = [env("DATABASE") ?? "", env("SCHEMA") ?? "", TABLE]
         .map(quote)
         .join(".");
      const config = {
         account: env("ACCOUNT"),
         username: env("USER"),
         password: env("PASSWORD"),
         warehouse: env("WAREHOUSE"),
         database: env("DATABASE"),
         schema: env("SCHEMA"),
         ...(env("ROLE") ? { role: env("ROLE") } : {}),
      };
      const sf = LIVE ? buildSnowflakeConnection("sf", config) : undefined;
      let lake: FileLake;

      const model = `
source: t is sf.table('${fqn}')
query: exact is t -> {
   where: ID < 100
   select: ID, BIG, AMOUNT, \`name\`, NTZ, LTZ, TZ, NTZ6
}
query: sub_us is t -> { select: ID, NTZ }
`;

      beforeAll(
         recorded("setup: create and fill the scratch table", async () => {
            await sf!.runSQL(
               `CREATE TABLE ${fqn} (ID NUMBER(38,0), BIG NUMBER(38,0), AMOUNT NUMBER(12,2), "name" VARCHAR COLLATE 'en-ci', NTZ TIMESTAMP_NTZ(9), LTZ TIMESTAMP_LTZ(9), TZ TIMESTAMP_TZ(9), NTZ6 TIMESTAMP_NTZ(6))`,
            );
            await sf!.runSQL(
               `INSERT INTO ${fqn} SELECT * FROM VALUES ` +
                  `(1, 9007199254740993, 1.10, 'a', '0001-01-01 00:00:00'::TIMESTAMP_NTZ(9), '0001-01-01 00:00:00 +00:00'::TIMESTAMP_LTZ(9), '0001-01-01 00:00:00 +00:00'::TIMESTAMP_TZ(9), '0001-01-01 00:00:00'::TIMESTAMP_NTZ(6)), ` +
                  `(2, ${"9".repeat(38)}, 2.20, 'b', '9999-12-31 23:59:59.999999'::TIMESTAMP_NTZ(9), '9999-12-31 23:59:59.999999 +00:00'::TIMESTAMP_LTZ(9), '9999-12-31 23:59:59.999999 +05:00'::TIMESTAMP_TZ(9), '2026-06-01 12:34:56.123456'::TIMESTAMP_NTZ(6)), ` +
                  `(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL), ` +
                  `(100, 0, 0, 'z', '2026-01-01 00:00:00.000000001'::TIMESTAMP_NTZ(9), NULL, NULL, NULL)`,
            );
            lake = await fileLake();
         }),
         120_000,
      );

      afterAll(async () => {
         await sf?.runSQL(`DROP TABLE IF EXISTS ${fqn}`).catch(() => undefined);
         await sf?.close();
         lake?.restore();
      });

      async function prepared(query: string) {
         const runtime = new SingleConnectionRuntime({
            connection: sf,
         } as never);
         return runtime
            .loadModel(model)
            .loadQueryByName(query)
            .getPreparedQuery();
      }

      async function planned(
         query: string,
         columns: PlannedExtract["columns"],
         over: Partial<PlannedExtract> = {},
      ): Promise<PlannedExtract> {
         const address = `${query}__x0123456789abcdef`;
         return {
            sourceEntityId: address,
            sourceID: `${query}@live.malloy`,
            target: `lake.${query}`,
            connection: "lake",
            address,
            queryName: query,
            modelPath: "live.malloy",
            line: 0,
            destination: { name: "lake", schema: "main" },
            originConnection: "sf",
            originDialect: "snowflake",
            sql: (await prepared(query)).getPreparedResult().sql,
            columns,
            upstreams: [],
            upstreamAddresses: {},
            exactCompare: [],
            ...over,
         };
      }

      const EXACT_COLUMNS: PlannedExtract["columns"] = [
         { name: "ID", type: "number" },
         { name: "BIG", type: "number" },
         { name: "AMOUNT", type: "number" },
         { name: "name", type: "string" },
         { name: "NTZ", type: "timestamp" },
         { name: "LTZ", type: "timestamp" },
         { name: "TZ", type: "timestamptz" },
         { name: "NTZ6", type: "timestamp" },
      ];

      const context = (): ExtractBuildContext => ({
         environment: {
            getApiConnection: () =>
               ({
                  name: "sf",
                  type: "snowflake",
                  snowflakeConnection: config,
               }) as never,
            getStorageDestination: () => lake.destination,
            getEnvironmentPath: () => lake.environmentPath,
         },
         managedSchemas: async () => new Set(["main"]),
      });

      async function build(
         p: PlannedExtract,
         generation: number,
         base?: ManifestEntry,
      ) {
         const checked = checkExtractInstructions(
            [
               {
                  sourceEntityId: p.sourceEntityId,
                  materializedTableId: `m-${p.queryName}-${generation}`,
                  physicalTableName: base
                     ? base.physicalTableName
                     : `${p.address}__g${generation}`,
                  destination: "lake",
                  extract: {
                     generation,
                     ...(base
                        ? {
                             mode: "incremental" as const,
                             base: {
                                generation: base.extract!.generation,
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
         const result = await buildExtracts(checked.extracts, context());
         return {
            entry: result.entries[p.sourceEntityId],
            failure: result.failures[p.sourceEntityId],
         };
      }

      const described = new Map<string, string | undefined>();

      it(
         "describes each column's type, and a quoted lower-case column's collation from INFORMATION_SCHEMA",
         recorded("describe", async () => {
            const d = await describeExtractColumns(
               sf!,
               extractQueryOf(await prepared("exact")),
               { target: { queryName: "exact" }, timeoutMs: 60_000 },
            );
            for (const c of d.columns) described.set(c.name, c.duckdbType);
            expect(Object.fromEntries(described)).toEqual({
               ID: "DECIMAL(38,0)",
               BIG: "DECIMAL(38,0)",
               AMOUNT: "DECIMAL(12,2)",
               name: "VARCHAR",
               NTZ: "TIMESTAMP",
               LTZ: "TIMESTAMP",
               TZ: "TIMESTAMP WITH TIME ZONE",
               NTZ6: "TIMESTAMP",
            });
            const name = d.columns.find((c) => c.name === "name");
            expect(name?.strings[0]?.comparison).toMatchObject({
               kind: "equality",
            });
            expect(d.findings.map((f) => [f.code, f.location.column])).toEqual([
               ["extract-collation-unacknowledged", "name"],
            ]);
         }),
         180_000,
      );

      it(
         "builds every timestamp exactly across Snowflake's range, as the describe types it",
         recorded("build", async () => {
            const p = await planned("exact", EXACT_COLUMNS);
            const built = await build(p, 1);
            expect(built.failure).toBeUndefined();
            const table = `${p.address}__g1`;
            const rows = await lake.query(
               `SELECT ID::VARCHAR AS id, BIG::VARCHAR AS big, AMOUNT::VARCHAR AS amount, "name", epoch_us(NTZ)::VARCHAR AS ntz, epoch_us(LTZ)::VARCHAR AS ltz, epoch_us(TZ)::VARCHAR AS tz, epoch_us(NTZ6)::VARCHAR AS ntz6 FROM lake.main.${table} ORDER BY ID`,
            );
            const year1 = us(1, 1, 1).toString();
            const last = "253402300799999999";
            expect(rows).toEqual([
               {
                  id: "1",
                  // Past 2^53: a DOUBLE would round it.
                  big: "9007199254740993",
                  amount: "1.10",
                  name: "a",
                  ntz: year1,
                  ltz: year1,
                  tz: year1,
                  ntz6: year1,
               },
               {
                  id: "2",
                  big: "9".repeat(38),
                  amount: "2.20",
                  name: "b",
                  ntz: last,
                  ltz: last,
                  // +05:00: the instant, five hours before its wall clock.
                  tz: (BigInt(last) - 5n * 3_600_000_000n).toString(),
                  ntz6: us(2026, 6, 1, 12, 34, 56, 123456).toString(),
               },
               {
                  id: "3",
                  big: null,
                  amount: null,
                  name: null,
                  ntz: null,
                  ltz: null,
                  tz: null,
                  ntz6: null,
               },
            ]);
            const stored = await lake.query(
               `SELECT column_name, data_type FROM duckdb_columns() WHERE database_name = '${lake.name}' AND table_name = '${table}' ORDER BY column_index`,
            );
            for (const r of stored) {
               const column = String(r.column_name);
               const want = described.get(column);
               if (want !== undefined && want !== r.data_type) {
                  typeDiffs.push({
                     column,
                     described: want,
                     stored: String(r.data_type),
                  });
               }
            }
            expect(stored.map((r) => r.column_name)).toEqual(
               EXACT_COLUMNS.map((c) => c.name),
            );
         }),
         300_000,
      );

      it(
         "fails extract-precision-lost on a value past the microsecond, naming its type",
         recorded("precision-lost", async () => {
            const p = await planned("sub_us", [
               { name: "ID", type: "number" },
               { name: "NTZ", type: "timestamp" },
            ]);
            const failed = await build(p, 1);
            expect(failed.failure).toMatchObject({
               code: "extract-precision-lost",
               retryable: false,
               reason:
                  "sub_us.NTZ holds 2026-01-01 00:00:00.000000001 on sf, a TIMESTAMP_NTZ(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
            });
         }),
         300_000,
      );

      it(
         "extends a generation with a delta bounded on a timestamp watermark",
         recorded("incremental", async () => {
            const p = await planned("exact", EXACT_COLUMNS, {
               address: "exact_inc__x0123456789abcdef",
               sourceEntityId: "exact_inc__x0123456789abcdef",
               incremental: { watermark: "NTZ6" },
            });
            const g1 = (await build(p, 1)).entry;
            expect(g1).toBeDefined();
            const g2 = await build(p, 2, g1);
            expect(g2.failure).toBeUndefined();
            expect(
               await lake.query(
                  `SELECT count(*)::INTEGER AS n FROM lake.main.${p.address}__g1`,
               ),
            ).toEqual([{ n: 3 }]);
         }),
         300_000,
      );
   },
);
