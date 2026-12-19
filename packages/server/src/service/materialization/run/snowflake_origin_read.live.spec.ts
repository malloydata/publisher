// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Snowflake extract against a real account, describe to build to a Malloy
 * query on the copy: scratch tables compiled through Malloy, described
 * (`describeExtractColumns`), built through DuckDB's `snowflake` passthrough
 * into a DuckLake destination on local files (`buildExtracts`, which
 * describes again at build), and read back, its values and types compared
 * with what the tables hold.
 *
 * Skipped unless `SNOWFLAKE_TEST_ACCOUNT`, `_USER`, `_PASSWORD`,
 * `_WAREHOUSE`, `_DATABASE` and `_SCHEMA` are set and
 * `SNOWFLAKE_TEST_CREATE_TABLES=1`; `SNOWFLAKE_TEST_ROLE` is used when set.
 * It creates `PUBLISHER_EXTRACT_READ_<ms>`, `_INC_<ms>` and `_DDL_<ms>` in
 * that schema and drops them after; the lake is a temporary directory,
 * removed after. `SNOWFLAKE_TEST_ALTER_SCHEMA=1` adds one case that sets the
 * schema's DEFAULT_DDL_COLLATION, creates a table, and puts the schema's
 * setting back as it found it.
 *
 * `SNOWFLAKE_LIVE_RESULTS` names a JSON file the run writes, every
 * `SNOWFLAKE_TEST_*` value redacted: each test's pass or fail and error,
 * each column whose stored type differs from the describe's (any fails the
 * build test), the types the passthrough delivered, the collation evidence,
 * and what a Malloy query on the copy answers.
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { describeExtractColumns } from "../../extracts/describe_extract";
import { extractQueryOf } from "../../../test_helpers/extract_query";
import { buildSnowflakeConnection } from "../../connections/snowflake_connection";
import type { OriginDescribe } from "../host";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { ManifestEntry } from "../domain/types";
import { type ExtractBuildContext } from "./extract_build";
import { buildExtracts } from "../../../test_helpers/extract_builds";
import {
   issuePassthroughRead,
   type BuildSessionDeps,
} from "./materialization_build_session";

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
const ALTER_SCHEMA = LIVE && env("ALTER_SCHEMA") === "1";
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
const evidence: Record<string, unknown> = {
   typeDiffs: [] as { column: string; described?: string; stored?: string }[],
};
const typeDiffs = evidence.typeDiffs as {
   column: string;
   described?: string;
   stored?: string;
}[];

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
      ? { ran: true, results, ...evidence }
      : { ran: false, skipped: `not set: ${MISSING.join(", ")}` };
   writeFileSync(
      RESULTS,
      redact(
         JSON.stringify(
            body,
            (_k, v) => (typeof v === "bigint" ? v.toString() : v),
            2,
         ),
      ) + "\n",
   );
});

const STAMP = Date.now();
const TABLE = `PUBLISHER_EXTRACT_READ_${STAMP}`;
const INC = `PUBLISHER_EXTRACT_READ_INC_${STAMP}`;
const DDL = `PUBLISHER_EXTRACT_READ_DDL_${STAMP}`;

/** Epoch microseconds of a UTC wall clock (any year: `Date.UTC` reads 0-99 as 1900-1999). */
function us(y: number, mo: number, d: number, h = 0, mi = 0, s = 0, u = 0) {
   const t = new Date(0);
   t.setUTCFullYear(y, mo - 1, d);
   t.setUTCHours(h, mi, s, 0);
   return (BigInt(t.getTime()) * 1000n + BigInt(u)).toString();
}

describe.skipIf(!LIVE)(
   "a Snowflake extract, described and built against a live account (creates and drops its tables)",
   () => {
      const quote = (n: string) => `"${n.replace(/"/g, '""')}"`;
      const fqnOf = (t: string) =>
         [env("DATABASE") ?? "", env("SCHEMA") ?? "", t].map(quote).join(".");
      const fqn = fqnOf(TABLE);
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
   select: ID, BIG, N18, I, N10, AMOUNT, \`name\`, NTZ, LTZ, TZ, NTZ6
}
query: sub_us is t -> { where: ID = 100; select: ID, NTZ }
query: big_over is t -> { where: ID = 101; select: ID, BIG }
query: sub_us_fixed is t -> { where: ID = 100; select: ID, NTZ is NTZ::"TIMESTAMP_NTZ(6)" }
source: inc is sf.table('${fqnOf(INC)}')
query: inc_ntz is inc -> { select: ID, NTZ, LTZ, TZ }
query: inc_ltz is inc -> { select: ID, NTZ, LTZ, TZ }
query: inc_tz is inc -> { select: ID, NTZ, LTZ, TZ }
`;

      const run = (sql: string) => sf!.runSQL(sql);

      beforeAll(
         recorded("setup: create and fill the scratch tables", async () => {
            await run(
               `CREATE TABLE ${fqn} (ID NUMBER(38,0), BIG NUMBER(38,0), N18 NUMBER(18,0), I INT, N10 NUMBER(10,0), AMOUNT NUMBER(12,2), "name" VARCHAR COLLATE 'en-ci', NTZ TIMESTAMP_NTZ(9), LTZ TIMESTAMP_LTZ(9), TZ TIMESTAMP_TZ(9), NTZ6 TIMESTAMP_NTZ(6))`,
            );
            const ntz = (v: string) => `'${v}'::TIMESTAMP_NTZ(9)`;
            const ltz = (v: string) => `'${v}'::TIMESTAMP_LTZ(9)`;
            const tz = (v: string) => `'${v}'::TIMESTAMP_TZ(9)`;
            const row = (...values: string[]) => `SELECT ${values.join(", ")}`;
            const nums = (id: number) =>
               `${id}, 9007199254740993, 123456789012345678, 9007199254740993, 1234567890, 1.10`;
            await run(
               `INSERT INTO ${fqn} ` +
                  [
                     row(
                        `1, 9007199254740993, 1, 1, 1, 1.10, 'a'`,
                        ntz("0001-01-01 00:00:00"),
                        ltz("0001-01-01 00:00:00 +00:00"),
                        tz("0001-01-01 00:00:00 +00:00"),
                        `'0001-01-01 00:00:00'::TIMESTAMP_NTZ(6)`,
                     ),
                     row(
                        `2, 9223372036854775807, 123456789012345678, 9007199254740993, 1234567890, 2.20, 'b'`,
                        ntz("9999-12-31 23:59:59.999999"),
                        ltz("9999-12-31 23:59:59.999999 +00:00"),
                        tz("9999-12-31 23:59:59.999999 +05:00"),
                        `'2026-06-01 12:34:56.123456'::TIMESTAMP_NTZ(6)`,
                     ),
                     row(
                        `3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL`,
                     ),
                     row(
                        `${nums(4)}, 'c'`,
                        ntz("1969-12-31 23:59:59.5"),
                        ltz("1969-12-31 23:59:59.5 +00:00"),
                        tz("1969-12-31 23:59:59.5 +00:00"),
                        "NULL",
                     ),
                     row(
                        `${nums(5)}, 'd'`,
                        ntz("1900-01-01 00:00:00.000001"),
                        ltz("1900-01-01 00:00:00.000001 +00:00"),
                        tz("1900-01-01 00:00:00.000001 +00:00"),
                        "NULL",
                     ),
                     row(
                        `${nums(6)}, 'e'`,
                        ntz("2026-03-08 01:30:00"),
                        ltz("2026-06-01 12:00:00 +05:00"),
                        tz("2026-03-08 01:30:00 -08:00"),
                        "NULL",
                     ),
                     row(
                        `${nums(7)}, 'f'`,
                        ntz("2026-01-01 00:00:00"),
                        ltz("2026-01-01 00:00:00 +00:00"),
                        `CONVERT_TIMEZONE('America/New_York', '2026-03-08 07:30:00 +00:00'::TIMESTAMP_TZ)::TIMESTAMP_TZ(9)`,
                        "NULL",
                     ),
                     row(
                        `${nums(8)}, 'g'`,
                        ntz("2026-01-01 00:00:00"),
                        ltz("2026-01-01 00:00:00 +00:00"),
                        tz("2026-01-01 00:00:00 -03:30"),
                        "NULL",
                     ),
                     row(
                        `101, 9223372036854775808, 1, 1, 1, 1.10, 'y'`,
                        "NULL",
                        "NULL",
                        "NULL",
                        "NULL",
                     ),
                     row(
                        `${nums(100)}, 'z'`,
                        ntz("2026-01-01 00:00:00.000000001"),
                        "NULL",
                        "NULL",
                        "NULL",
                     ),
                  ].join(" UNION ALL "),
            );
            await run(
               `CREATE TABLE ${fqnOf(INC)} (ID NUMBER(38,0), NTZ TIMESTAMP_NTZ(9), LTZ TIMESTAMP_LTZ(9), TZ TIMESTAMP_TZ(9))`,
            );
            await run(
               `INSERT INTO ${fqnOf(INC)} SELECT 1, '2026-01-01 00:00:00'::TIMESTAMP_NTZ, '2026-01-01 00:00:00 +00:00'::TIMESTAMP_LTZ, '2026-01-01 00:00:00 -08:00'::TIMESTAMP_TZ UNION ALL SELECT 2, '2026-01-02 00:00:00'::TIMESTAMP_NTZ, '2026-01-02 00:00:00 +00:00'::TIMESTAMP_LTZ, '2026-01-02 00:00:00 -08:00'::TIMESTAMP_TZ`,
            );
            lake = await fileLake();
         }),
         180_000,
      );

      afterAll(async () => {
         for (const t of [TABLE, INC, DDL]) {
            await run(`DROP TABLE IF EXISTS ${fqnOf(t)}`).catch(
               () => undefined,
            );
         }
         await sf?.close();
         lake?.restore();
      });

      async function prepared(query: string, text = model) {
         const runtime = new SingleConnectionRuntime({
            connection: sf,
         } as never);
         return runtime
            .loadModel(text)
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
            table: `${query}`,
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
         { name: "N18", type: "number" },
         { name: "I", type: "number" },
         { name: "N10", type: "number" },
         { name: "AMOUNT", type: "number" },
         { name: "name", type: "string" },
         { name: "NTZ", type: "timestamp" },
         { name: "LTZ", type: "timestamp" },
         { name: "TZ", type: "timestamptz" },
         { name: "NTZ6", type: "timestamp" },
      ];

      const INC_COLUMNS: PlannedExtract["columns"] = [
         { name: "ID", type: "number" },
         { name: "NTZ", type: "timestamp" },
         { name: "LTZ", type: "timestamp" },
         { name: "TZ", type: "timestamptz" },
      ];

      const describeOrigin: OriginDescribe = (connection, sql, options) =>
         describeExtractColumns(connection, { sql, columns: [] }, options);

      /** The types the passthrough delivered, by query, before any cast. */
      const arrived: Record<string, Record<string, string>> = {};
      evidence.arrivedTypes = arrived;

      const context = (query: string): ExtractBuildContext => {
         const deps: BuildSessionDeps = {
            read: async (session, type, handle, sql, metadata) => {
               const r = await issuePassthroughRead(
                  session,
                  type,
                  handle,
                  sql,
                  metadata,
               );
               try {
                  const described = await session.runSQL(
                     `DESCRIBE ${r.selectSQL}`,
                  );
                  arrived[query] = Object.fromEntries(
                     (described.rows as Record<string, unknown>[]).map((c) => [
                        String(c.column_name),
                        String(c.column_type),
                     ]),
                  );
               } catch (error) {
                  arrived[query] = {
                     error:
                        error instanceof Error ? error.message : String(error),
                  };
               }
               return r;
            },
         };
         return {
            owner: "e1/pkg",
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
            originConnection: async () => sf! as never,
            describeOrigin,
            deps,
         };
      };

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
         const result = await buildExtracts(
            checked.extracts,
            context(p.queryName),
         );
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
            evidence.described = Object.fromEntries(
               d.columns.map((c) => [c.name, [c.originType, c.duckdbType]]),
            );
            expect(Object.fromEntries(described)).toEqual({
               ID: "BIGINT",
               BIG: "BIGINT",
               N18: "BIGINT",
               I: "BIGINT",
               N10: "BIGINT",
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
         "builds every column as the describe types it, every timestamp exactly across Snowflake's range, and a Malloy query on the copy answers the same",
         recorded("build", async () => {
            const p = await planned("exact", EXACT_COLUMNS);
            const built = await build(p, 1);
            expect(built.failure).toBeUndefined();
            const table = `${p.address}__g1`;
            const stored = await lake.query(
               `SELECT column_name, data_type FROM duckdb_columns() WHERE database_name = '${lake.name}' AND table_name = '${table}' ORDER BY column_index`,
            );
            for (const r of stored) {
               const column = String(r.column_name);
               if (described.get(column) !== r.data_type) {
                  typeDiffs.push({
                     column,
                     described: described.get(column),
                     stored: String(r.data_type),
                  });
               }
            }
            evidence.storedTypes = Object.fromEntries(
               stored.map((r) => [r.column_name, r.data_type]),
            );
            // The passthrough's epochs arrive as integers; numbers never as a float.
            const types = arrived.exact ?? {};
            for (const c of ["NTZ", "LTZ", "TZ", "NTZ6"]) {
               expect([c, types[c]]).toEqual([
                  c,
                  expect.stringMatching(
                     /^(BIGINT|HUGEINT|DECIMAL\((1[89]|[23]\d),0\))$/,
                  ),
               ]);
            }
            for (const c of ["ID", "N10", "AMOUNT"]) {
               expect([
                  c,
                  types[c] !== undefined && !/DOUBLE|FLOAT/.test(types[c]),
               ]).toEqual([c, true]);
            }
            expect(typeDiffs).toEqual([]);
            const rows = await lake.query(
               `SELECT ID::VARCHAR AS id, BIG::VARCHAR AS big, N18::VARCHAR AS n18, I::VARCHAR AS i, N10::VARCHAR AS n10, AMOUNT::VARCHAR AS amount, "name", epoch_us(NTZ)::VARCHAR AS ntz, epoch_us(LTZ)::VARCHAR AS ltz, epoch_us(TZ)::VARCHAR AS tz, epoch_us(NTZ6)::VARCHAR AS ntz6 FROM lake.main.${table} ORDER BY ID`,
            );
            const byId = new Map(rows.map((r) => [String(r.id), r]));
            const year1 = us(1, 1, 1);
            const last = "253402300799999999";
            expect(byId.get("1")).toMatchObject({
               big: "9007199254740993",
               ntz: year1,
               ltz: year1,
               tz: year1,
               ntz6: year1,
            });
            expect(byId.get("2")).toMatchObject({
               big: "9223372036854775807",
               n18: "123456789012345678",
               i: "9007199254740993",
               n10: "1234567890",
               amount: "2.20",
               ntz: last,
               ltz: last,
               // +05:00: the instant, five hours before its wall clock.
               tz: (BigInt(last) - 5n * 3_600_000_000n).toString(),
               ntz6: us(2026, 6, 1, 12, 34, 56, 123456),
            });
            expect(byId.get("3")).toMatchObject({
               big: null,
               ntz: null,
               tz: null,
            });
            // Before 1970: negative, whatever way a fractional second rounds.
            expect(byId.get("4")).toMatchObject({
               ntz: "-500000",
               ltz: "-500000",
               tz: "-500000",
            });
            const y1900 = us(1900, 1, 1, 0, 0, 0, 1);
            expect(byId.get("5")).toMatchObject({
               ntz: y1900,
               ltz: y1900,
               tz: y1900,
            });
            expect(byId.get("6")).toMatchObject({
               ntz: us(2026, 3, 8, 1, 30),
               // LTZ inserted at +05:00: its UTC instant.
               ltz: us(2026, 6, 1, 7),
               tz: us(2026, 3, 8, 9, 30),
            });
            // The DST boundary: 07:30 UTC, whatever New York's offset.
            expect(byId.get("7")).toMatchObject({ tz: us(2026, 3, 8, 7, 30) });
            expect(byId.get("8")).toMatchObject({ tz: us(2026, 1, 1, 3, 30) });
            // A Malloy query on the copy.
            const q = new DuckDBConnection("lakeq", ":memory:");
            try {
               await q.runSQL("INSTALL ducklake");
               await q.runSQL("LOAD ducklake");
               await q.runSQL(
                  `ATTACH 'ducklake:${join(lake.environmentPath, "catalog.ducklake")}' AS lake (DATA_PATH '${join(lake.environmentPath, "data")}/', READ_ONLY)`,
               );
               const answer = await new SingleConnectionRuntime({
                  connection: q,
               } as never)
                  .loadModel(`source: c is lakeq.table('lake.main.${table}')`)
                  .loadQuery(
                     "run: c -> { where: ID = 2; select: ID, BIG, N18, I, N10, AMOUNT }",
                  )
                  .run();
               const [malloyRow] = answer.data.toObject() as Record<
                  string,
                  unknown
               >[];
               evidence.malloyResults = Object.fromEntries(
                  Object.entries(malloyRow ?? {}).map(([k, v]) => [
                     k,
                     { value: String(v), js: typeof v },
                  ]),
               );
               expect(String(malloyRow?.BIG)).toBe("9223372036854775807");
               expect(String(malloyRow?.N18)).toBe("123456789012345678");
               expect(String(malloyRow?.I)).toBe("9007199254740993");
               expect(String(malloyRow?.N10)).toBe("1234567890");
            } finally {
               await q.close();
            }
         }),
         600_000,
      );

      it(
         "fails extract-precision-lost on a value past the microsecond, naming its type, and its fix's cast truncates",
         recorded("precision-lost", async () => {
            const failed = await build(
               await planned("sub_us", [
                  { name: "ID", type: "number" },
                  { name: "NTZ", type: "timestamp" },
               ]),
               1,
            );
            expect(failed.failure).toMatchObject({
               code: "extract_finding",
               extractFinding: { code: "extract-precision-lost" },
               retryable: false,
               reason:
                  "sub_us.NTZ holds 2026-01-01 00:00:00.000000001 on sf, a TIMESTAMP_NTZ(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
            });
            const fixed = await planned("sub_us_fixed", [
               { name: "ID", type: "number" },
               { name: "NTZ", type: "timestamp" },
            ]);
            const built = await build(fixed, 1);
            expect(built.failure).toBeUndefined();
            expect(
               await lake.query(
                  `SELECT epoch_us(NTZ)::VARCHAR AS ntz FROM lake.main.${fixed.address}__g1`,
               ),
            ).toEqual([{ ntz: us(2026, 1, 1) }]);
         }),
         600_000,
      );

      it(
         "refuses an integer outside the signed 64-bit range with extract-precision-lost, writing nothing",
         recorded("bigint-range", async () => {
            const p = await planned("big_over", [
               { name: "ID", type: "number" },
               { name: "BIG", type: "number" },
            ]);
            const failed = await build(p, 1);
            expect(failed.failure).toMatchObject({
               code: "extract_finding",
               extractFinding: { code: "extract-precision-lost" },
               retryable: false,
               reason:
                  "big_over.BIG holds 9223372036854775808 on sf, a NUMBER(38,0) past the signed 64-bit range; the extract stores it as a BIGINT",
            });
            expect(
               await lake.query(
                  `SELECT count(*) AS n FROM duckdb_tables() WHERE database_name = '${lake.name}' AND table_name = '${p.address}__g1'`,
               ),
            ).toEqual([{ n: "0" }]);
         }),
         300_000,
      );

      it(
         "extends a generation on an NTZ, an LTZ and a TZ watermark with exactly the rows inserted since",
         recorded("incremental", async () => {
            const queries = ["inc_ntz", "inc_ltz", "inc_tz"] as const;
            const watermark = { inc_ntz: "NTZ", inc_ltz: "LTZ", inc_tz: "TZ" };
            const first: Record<string, ManifestEntry> = {};
            for (const q of queries) {
               const p = await planned(q, INC_COLUMNS, {
                  incremental: { watermark: watermark[q] },
               });
               const g1 = await build(p, 1);
               expect(`${q}: ${g1.failure?.reason ?? "built"}`).toBe(
                  `${q}: built`,
               );
               first[q] = g1.entry;
            }
            await run(
               `INSERT INTO ${fqnOf(INC)} SELECT 3, '2026-01-03 00:00:00'::TIMESTAMP_NTZ, '2026-01-03 00:00:00 +00:00'::TIMESTAMP_LTZ, '2026-01-03 00:00:00 -08:00'::TIMESTAMP_TZ UNION ALL SELECT 4, '2026-01-04 00:00:00.5'::TIMESTAMP_NTZ, '2026-01-04 00:00:00.5 +05:00'::TIMESTAMP_LTZ, '2026-01-04 00:00:00.5 -08:00'::TIMESTAMP_TZ`,
            );
            for (const q of queries) {
               const p = await planned(q, INC_COLUMNS, {
                  incremental: { watermark: watermark[q] },
               });
               const g2 = await build(p, 2, first[q]);
               expect(`${q}: ${g2.failure?.reason ?? "built"}`).toBe(
                  `${q}: built`,
               );
               const rows = await lake.query(
                  `SELECT ID::INTEGER AS id, count(*)::INTEGER AS n FROM lake.main.${p.address}__g1 GROUP BY ID ORDER BY ID`,
               );
               expect([q, rows]).toEqual([
                  q,
                  [1, 2, 3, 4].map((id) => ({ id, n: 1 })),
               ]);
            }
         }),
         900_000,
      );

      it(
         "reads a column created under a table's DEFAULT_DDL_COLLATION, unset since, never as byte-wise",
         recorded("ddl-collation-table", async () => {
            await run(
               `CREATE TABLE ${fqnOf(DDL)} (NAME VARCHAR) DEFAULT_DDL_COLLATION = 'en-ci'`,
            );
            await run(`ALTER TABLE ${fqnOf(DDL)} UNSET DEFAULT_DDL_COLLATION`);
            const catalog = await run(
               `SELECT COLLATION_NAME AS "c" FROM ${quote(env("DATABASE") ?? "")}.INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '${(env("SCHEMA") ?? "").replace(/'/g, "''")}' AND TABLE_NAME = '${DDL}'`,
            );
            const d = await describeExtractColumns(
               sf!,
               extractQueryOf(
                  await prepared(
                     "q",
                     `source: d is sf.table('${fqnOf(DDL)}')\nquery: q is d -> { select: NAME }\n`,
                  ),
               ),
               { target: { queryName: "q" }, timeoutMs: 60_000 },
            );
            const verdict = d.columns[0]?.strings[0]?.comparison;
            evidence.ddlCollationTable = {
               collationName: catalog.rows[0]?.c ?? null,
               verdict,
            };
            expect(verdict?.kind).not.toBe("bytewise");
         }),
         180_000,
      );

      it.skipIf(!ALTER_SCHEMA)(
         "reads a column created under the schema's DEFAULT_DDL_COLLATION, unset since, never as byte-wise (SNOWFLAKE_TEST_ALTER_SCHEMA=1)",
         recorded("ddl-collation-schema", async () => {
            const schema = [env("DATABASE") ?? "", env("SCHEMA") ?? ""]
               .map(quote)
               .join(".");
            const before = await run(
               `SHOW PARAMETERS LIKE 'DEFAULT_DDL_COLLATION' IN SCHEMA ${schema}`,
            );
            const row = (before.rows as Record<string, unknown>[])[0] ?? {};
            const level = String(row.level ?? row.LEVEL ?? "");
            const value = String(row.value ?? row.VALUE ?? "");
            const table = fqnOf(`${DDL}_S`);
            try {
               await run(
                  `ALTER SCHEMA ${schema} SET DEFAULT_DDL_COLLATION = 'en-ci'`,
               );
               await run(`CREATE TABLE ${table} (NAME VARCHAR)`);
            } finally {
               await run(
                  level === "SCHEMA"
                     ? `ALTER SCHEMA ${schema} SET DEFAULT_DDL_COLLATION = '${value.replace(/'/g, "''")}'`
                     : `ALTER SCHEMA ${schema} UNSET DEFAULT_DDL_COLLATION`,
               );
            }
            try {
               const catalog = await run(
                  `SELECT COLLATION_NAME AS "c" FROM ${quote(env("DATABASE") ?? "")}.INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '${(env("SCHEMA") ?? "").replace(/'/g, "''")}' AND TABLE_NAME = '${DDL}_S'`,
               );
               const d = await describeExtractColumns(
                  sf!,
                  extractQueryOf(
                     await prepared(
                        "q",
                        `source: d is sf.table('${table}')\nquery: q is d -> { select: NAME }\n`,
                     ),
                  ),
                  { target: { queryName: "q" }, timeoutMs: 60_000 },
               );
               const verdict = d.columns[0]?.strings[0]?.comparison;
               evidence.ddlCollationSchema = {
                  collationName: catalog.rows[0]?.c ?? null,
                  verdict,
               };
               expect(verdict?.kind).not.toBe("bytewise");
            } finally {
               await run(`DROP TABLE IF EXISTS ${table}`).catch(
                  () => undefined,
               );
            }
         }),
         180_000,
      );
   },
);
