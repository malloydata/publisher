// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Snowflake's exact read of an extract: the SQL it sends Snowflake, and,
 * end to end through `buildExtracts` into a DuckLake destination on local
 * files, what the build stores from what the passthrough delivers.
 *
 * Recorded: there is no Snowflake container. The build describes the query
 * at build through a recorded describe (the columns below), the build
 * session's `snowflake_query` is a macro that answers the session checks
 * (`SHOW PARAMETERS`) as a pinned session does, and the read itself
 * (`deps.read`) answers a DuckDB SELECT shaped as the passthrough delivers
 * Snowflake's rows: NUMBER as DECIMAL, each timestamp as its microseconds in
 * a DECIMAL(18,0), each check as a DECIMAL(1,0) and each witness as VARCHAR.
 * snowflake_origin_read.live.spec.ts runs the same against a real account.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import type { ExtractDescribedColumn } from "../../extracts/extract_types";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { ManifestEntry } from "../domain/types";
import { type ExtractBuildContext } from "./extract_build";
import { buildExtracts } from "../../../test_helpers/extract_builds";
import { originReadFor } from "./extract_origin_read";
import type { BuildSessionDeps } from "./materialization_build_session";
import { snowflakeOriginRead } from "./snowflake_origin_read";

const ADDRESS = "events__x0123456789abcdef";

function planned(over: Partial<PlannedExtract> = {}): PlannedExtract {
   return {
      sourceEntityId: ADDRESS,
      sourceID: "events_extract@a.malloy",
      target: "credible.events",
      connection: "credible",
      table: "events",
      address: ADDRESS,
      queryName: "events_extract",
      modelPath: "a.malloy",
      line: 3,
      destination: { name: "lake", schema: "main" },
      originConnection: "sf",
      originDialect: "snowflake",
      sql: `SELECT base."id" as "id", base."n10" as "n10", base."created_at" as "created_at", base."seen_at" as "seen_at", base."big" as "big" FROM ANALYTICS.PUBLIC.EVENTS as base`,
      columns: [
         { name: "id", type: "number" },
         { name: "n10", type: "number" },
         { name: "created_at", type: "timestamp" },
         { name: "seen_at", type: "timestamptz" },
         { name: "big", type: "number" },
      ],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      ...over,
   };
}

const column = (
   name: string,
   originType: string,
   duckdbType: string,
): ExtractDescribedColumn => ({ name, originType, duckdbType, strings: [] });

/** The query's columns as the recorded describe answers them at build. */
const DESCRIBED = [
   column("id", "NUMBER(18,0)", "BIGINT"),
   column("n10", "NUMBER(10,0)", "BIGINT"),
   column("created_at", "TIMESTAMP_NTZ(9)", "TIMESTAMP"),
   column("seen_at", "TIMESTAMP_TZ(9)", "TIMESTAMP WITH TIME ZONE"),
   column("big", "NUMBER(38,0)", "BIGINT"),
];

describe("the Snowflake read's SQL", () => {
   const read = snowflakeOriginRead(planned(), DESCRIBED);
   const sql = read.wrap(planned().sql);

   it("counts each timestamp's microseconds from the epoch to its UTC wall clock, in place", () => {
      expect(sql).toContain(
         `SELECT q."id", q."n10", ` +
            `DATEDIFF(MICROSECOND, TO_TIMESTAMP_NTZ(0), q."created_at"::TIMESTAMP_NTZ)::NUMBER(18,0) AS "created_at", ` +
            `(DATEDIFF(MICROSECOND, TO_TIMESTAMP_NTZ(0), q."seen_at"::TIMESTAMP_NTZ) - ` +
            `IFF(LEFT(TO_VARCHAR(q."seen_at", 'TZH:TZM'), 1) = '-', -1, 1) * (TO_NUMBER(SUBSTR(TO_VARCHAR(q."seen_at", 'TZH:TZM'), 2, 2)) * 60 + TO_NUMBER(SUBSTR(TO_VARCHAR(q."seen_at", 'TZH:TZM'), 5, 2))) * 60000000)::NUMBER(18,0) AS "seen_at", `,
      );
      expect(sql).toContain(`FROM (\n${planned().sql}\n) AS q`);
      expect(sql).not.toContain("EPOCH_MICROSECOND");
   });

   it("adds an integer check and a witness per timestamp, and a range check for a TZ", () => {
      expect(read.checks).toEqual([
         "__publisher_sub_us_0",
         "__publisher_sub_us_1",
         "__publisher_range_1",
         "__publisher_bigint_3",
      ]);
      expect(read.witnesses).toEqual({
         __publisher_sub_us_0: "__publisher_sub_us_value_0",
         __publisher_sub_us_1: "__publisher_sub_us_value_1",
         __publisher_range_1: "__publisher_range_value_1",
         __publisher_bigint_3: "__publisher_bigint_value_3",
      });
      // An integer of more than 18 digits, stored as BIGINT: its range.
      expect(sql).toContain(
         `IFF((q."big" < -9223372036854775808 OR q."big" > 9223372036854775807), 0, 1) AS "__publisher_bigint_3", ` +
            `IFF((q."big" < -9223372036854775808 OR q."big" > 9223372036854775807), SYSTEM$TYPEOF(q."big") || ' ' || TO_VARCHAR(q."big"), NULL) AS "__publisher_bigint_value_3"`,
      );
      expect(sql).toContain(
         `IFF(MOD(DATE_PART(NANOSECOND, q."created_at"), 1000) <> 0, 0, 1) AS "__publisher_sub_us_0"`,
      );
      expect(sql).toContain(
         `IFF(MOD(DATE_PART(NANOSECOND, q."created_at"), 1000) <> 0, SYSTEM$TYPEOF(q."created_at") || ' ' || TO_VARCHAR(q."created_at", 'YYYY-MM-DD HH24:MI:SS.FF9'), NULL) AS "__publisher_sub_us_value_0"`,
      );
      expect(sql).toMatch(
         /IFF\(\(\(DATEDIFF.* < -62135596800000000 OR \(DATEDIFF.* > 253402300799999999\), 0, 1\) AS "__publisher_range_1"/,
      );
      expect(sql).toContain(
         `TO_VARCHAR(q."seen_at", 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'), NULL) AS "__publisher_range_value_1"`,
      );
   });

   it("wraps a delta's bounded SQL as it wraps the plan's, so the bound compares the origin's timestamp", () => {
      const bounded = `SELECT * FROM (${planned().sql}) d WHERE d."created_at" > X`;
      expect(read.wrap(bounded)).toBe(sql.replace(planned().sql, bounded));
   });

   it("is production's read for snowflake, and refused without the columns described at build", () => {
      expect(
         originReadFor("snowflake", planned(), undefined, DESCRIBED).checks,
      ).toHaveLength(4);
      expect(() => originReadFor("snowflake", planned())).toThrow(
         "its origin sf is described at build, which this run cannot",
      );
   });

   it("casts every column to its described type, passing every other column through", async () => {
      const session = new DuckDBConnection("sf_select", ":memory:");
      try {
         const delivered = `SELECT 7::DECIMAL(18,0) AS "id", 10::DECIMAL(10,0) AS "n10", 0::DECIMAL(18,0) AS "created_at", 0::DECIMAL(18,0) AS "seen_at", 9223372036854775807::DECIMAL(38,0) AS "big", 1::DECIMAL(1,0) AS "__publisher_sub_us_0", NULL::VARCHAR AS "__publisher_sub_us_value_0", COUNT(*) OVER () AS "__publisher_total"`;
         const rows = (
            await session.runSQL(
               `SELECT COLUMNS(*)::VARCHAR, typeof(n10) AS n10_type, typeof(big) AS big_type FROM (${read.select!(delivered)})`,
            )
         ).rows;
         expect(rows).toEqual([
            {
               id: "7",
               n10: "10",
               created_at: "1970-01-01 00:00:00",
               seen_at: "1970-01-01 00:00:00+00",
               big: "9223372036854775807",
               __publisher_sub_us_0: "1",
               __publisher_sub_us_value_0: null,
               __publisher_total: "1",
               n10_type: "BIGINT",
               big_type: "BIGINT",
            },
         ]);
      } finally {
         await session.close();
      }
   });

   it("refuses a column that arrives as a type its stored type does not take exactly: text for a DECIMAL, a BLOB for text", async () => {
      const typed = snowflakeOriginRead(planned(), [
         column("amount", "NUMBER(12,2)", "DECIMAL(12,2)"),
         column("label", "VARCHAR(10)", "VARCHAR"),
      ]);
      const session = new DuckDBConnection("sf_arrivals", ":memory:");
      try {
         const run = (amount: string, label: string) =>
            session.runSQL(
               `SELECT * FROM (${typed.select!(`SELECT ${amount} AS "amount", ${label} AS "label"`)})`,
            );
         // Exact arrivals are taken.
         expect(
            (await run("1.50::DECIMAL(12,2)", "'a'::VARCHAR")).rows,
         ).toHaveLength(1);
         expect((await run("1.5::DECIMAL(38,3)", "'a'")).rows).toHaveLength(1);
         await expect(run("'1.505'::VARCHAR", "'a'")).rejects.toThrow(
            "events_extract.amount arrived through the Snowflake passthrough as VARCHAR, which does not match the schema of its read: DECIMAL(12,2) does not hold its value",
         );
         await expect(run("1.5::DOUBLE", "'a'")).rejects.toThrow(
            "arrived through the Snowflake passthrough as DOUBLE",
         );
         await expect(run("1.50::DECIMAL(12,2)", "'a'::BLOB")).rejects.toThrow(
            "events_extract.label arrived through the Snowflake passthrough as BLOB, which does not match the schema of its read: VARCHAR does not hold its value",
         );
      } finally {
         await session.close();
      }
   });

   it("F-59: reads a TZ offset from its TZH:TZM text, never from a TZM format alone, which Snowflake refuses (100038)", () => {
      // Every format mask the read hands TO_VARCHAR is one Snowflake reads:
      // TZM is a format element only after TZH.
      const masks = [...sql.matchAll(/TO_VARCHAR\([^()]*, '([^']*)'\)/g)].map(
         (m) => m[1],
      );
      expect(masks.length).toBeGreaterThan(0);
      for (const mask of masks) {
         expect(mask.replaceAll("TZH:TZM", "")).not.toMatch(/TZ[HM]/);
      }
   });

   it("F-59: reads a TZ offset signed from its TZH:TZM text, so -03:30 is -210 minutes and -00:30 is -30", async () => {
      const minutes =
         /\) - (IFF\(.*\)\)) \* 60000000\)::NUMBER\(18,0\) AS "seen_at"/.exec(
            sql,
         )?.[1];
      expect(minutes).toContain(`TO_VARCHAR(q."seen_at", 'TZH:TZM')`);
      // The same arithmetic in DuckDB, for the texts Snowflake gives
      // TZH:TZM at -03:30, +05:45, -00:30 and +00:00.
      const session = new DuckDBConnection("sf_offsets", ":memory:");
      try {
         const at = async (offset: string) => {
            const expr = minutes!
               .replaceAll(`TO_VARCHAR(q."seen_at", 'TZH:TZM')`, `'${offset}'`)
               .replace(
                  /TO_NUMBER\(([^()]*\([^()]*\))\)/g,
                  "CAST($1 AS INTEGER)",
               )
               .replaceAll("SUBSTR(", "substr(")
               .replaceAll("IFF(", "if(");
            const [row] = (await session.runSQL(`SELECT ${expr} AS m`)).rows;
            return Number(row.m);
         };
         expect(await at("-03:30")).toBe(-210);
         expect(await at("+05:45")).toBe(345);
         expect(await at("-00:30")).toBe(-30);
         expect(await at("+00:00")).toBe(0);
      } finally {
         await session.close();
      }
   });

   it("reads a flagged check's witness into extract-precision-lost: a digit past the microsecond, with a cast of its kind, or an instant outside years 1 to 9999", () => {
      const findings = read.findings({
         __publisher_sub_us_0: 0,
         __publisher_sub_us_value_0:
            "TIMESTAMP_LTZ(9)[SB16] 2026-01-01 00:00:00.000000001 +00:00",
         __publisher_sub_us_1: 1,
         __publisher_sub_us_value_1: null,
         __publisher_range_1: 0,
         __publisher_range_value_1:
            "TIMESTAMP_TZ(9)[SB16] 9999-12-31 23:00:00.000000000 -05:00",
      });
      const location = (c: string) => ({
         file: "a.malloy",
         line: 3,
         queryName: "events_extract",
         column: c,
      });
      expect(findings).toEqual([
         {
            code: "extract-precision-lost",
            severity: "error",
            location: location("created_at"),
            message:
               "events_extract.created_at holds 2026-01-01 00:00:00.000000001 +00:00 on sf, a TIMESTAMP_LTZ(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
            why: "an extract must hold every value exactly, and its timestamps hold microseconds",
            fix: [
               {
                  requiresConfirmation: true,
                  note: "truncates to the microsecond at the origin",
                  edits: [
                     {
                        kind: "set_query_column",
                        queryName: "events_extract",
                        column: "created_at",
                        expression: 'created_at::"TIMESTAMP_LTZ(6)"',
                     },
                  ],
               },
            ],
         },
         {
            code: "extract-precision-lost",
            severity: "error",
            location: location("seen_at"),
            message:
               "events_extract.seen_at holds 9999-12-31 23:00:00.000000000 -05:00 on sf, a TIMESTAMP_TZ(9) whose instant falls outside years 1 to 9999; the extract stores timestamps in years 1 to 9999",
            why: "an extract must hold every value exactly, and its timestamps hold years 1 to 9999",
            fix: [],
         },
      ]);
   });
});

describe("a Snowflake extract built through the passthrough (recorded)", () => {
   let lake: FileLake;

   beforeEach(async () => {
      lake = await fileLake();
   });

   afterEach(() => {
      lake.restore();
   });

   /**
    * What the passthrough delivers for the read: `rows` of (id, n10,
    * created_at us, seen_at us, sub-us witness 0, sub-us witness 1, range
    * witness 1, big, bigint witness 3), each check 0 where its witness is
    * set.
    */
   const delivered = (
      rows: string,
      types = [
         "DECIMAL(38,0)",
         "DECIMAL(10,0)",
         "DECIMAL(18,0)",
         "DECIMAL(18,0)",
         "DECIMAL(38,0)",
      ],
   ) => {
      const check = (w: string, name: string) =>
         `CAST(CASE WHEN ${w} IS NULL THEN 1 ELSE 0 END AS DECIMAL(1,0)) AS "${name}", CAST(${w} AS VARCHAR) AS "${name.replace(/_(\d+)$/, "_value_$1")}"`;
      return (
         `SELECT CAST(id AS ${types[0]}) AS "id", CAST(n10 AS ${types[1]}) AS "n10", CAST(c AS ${types[2]}) AS "created_at", CAST(s AS ${types[3]}) AS "seen_at", CAST(big AS ${types[4]}) AS "big", ` +
         `${check("k0", "__publisher_sub_us_0")}, ${check("k1", "__publisher_sub_us_1")}, ${check("r1", "__publisher_range_1")}, ${check("b3", "__publisher_bigint_3")} ` +
         `FROM (VALUES ${rows}) t(id, n10, c, s, k0, k1, r1, big, b3)`
      );
   };

   /** The build's Snowflake origin: each read records its SQL and answers `answer`. */
   function context(
      answer: (sql: string) => string,
      sent: string[],
      described: ExtractDescribedColumn[] = DESCRIBED,
   ) {
      const deps: BuildSessionDeps = {
         federate: async (session) => {
            // The session checks read back a pinned session.
            await session.runSQL(
               `CREATE TEMP MACRO snowflake_query(q, s) AS TABLE SELECT * FROM (VALUES ('TIMEZONE', 'UTC'), ('WEEK_START', '7'), ('TIMESTAMP_INPUT_FORMAT', 'AUTO'), ('DATE_INPUT_FORMAT', 'AUTO')) t(key, value)`,
            );
            return {
               handle: "sf_secret",
               sourceType: "snowflake" as const,
               close: async () => {},
            };
         },
         read: async (_session, _type, _handle, sql) => {
            sent.push(sql);
            return { selectSQL: answer(sql), jobId: null, cost: null };
         },
      };
      const ctx: ExtractBuildContext = {
         environment: {
            getApiConnection: () =>
               ({
                  name: "sf",
                  type: "snowflake",
                  snowflakeConnection: {},
               }) as never,
            getStorageDestination: () => lake.destination,
            getEnvironmentPath: () => lake.environmentPath,
         },
         managedSchemas: async () => new Set(["main"]),
         originConnection: async () => ({}) as never,
         describeOrigin: async () => ({
            columns: described,
            findings: [],
            notices: [],
         }),
         deps,
      };
      return ctx;
   }

   async function build(
      p: PlannedExtract,
      generation: number,
      ctx: ExtractBuildContext,
      base?: ManifestEntry,
   ) {
      const checked = checkExtractInstructions(
         [
            {
               sourceEntityId: p.sourceEntityId,
               materializedTableId: `m-${generation}`,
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
      const result = await buildExtracts(checked.extracts, ctx);
      return {
         entry: result.entries[p.sourceEntityId],
         failure: result.failures[p.sourceEntityId],
      };
   }

   const stored = (table: string) =>
      lake.query(
         `SELECT id::VARCHAR AS id, n10::VARCHAR AS n10, created_at::VARCHAR AS created_at, seen_at::VARCHAR AS seen_at, big::VARCHAR AS big FROM lake.main.${table} ORDER BY id`,
      );

   const columnTypes = (table: string) =>
      lake.query(
         `SELECT column_name, data_type FROM duckdb_columns() WHERE database_name = '${lake.name}' AND table_name = '${table}' ORDER BY column_index`,
      );

   const tableCount = (table: string) =>
      lake.query(
         `SELECT count(*) AS n FROM duckdb_tables() WHERE database_name = '${lake.name}' AND table_name = '${table}'`,
      );

   it("stores every column as the describe types it, every timestamp exactly across Snowflake's range, and drops the checks", async () => {
      const sent: string[] = [];
      // Year 1, year 9999 at its last microsecond, before 1970 by half a
      // second, and NULLs.
      const rows =
         `(1, 10, -62135596800000000, 0, NULL, NULL, NULL, 1, NULL), ` +
         `(2, 20, 253402300799999999, 1767225600123456, NULL, NULL, NULL, 1, NULL), ` +
         `(3, 30, -500000, -500000, NULL, NULL, NULL, 1, NULL), ` +
         `(4, NULL, NULL, NULL, NULL, NULL, NULL, 1, NULL)`;
      const built = await build(
         planned(),
         1,
         context(() => delivered(rows), sent),
      );
      expect(built.failure).toBeUndefined();
      expect(sent).toEqual([
         snowflakeOriginRead(planned(), DESCRIBED).wrap(planned().sql),
      ]);
      const table = `${ADDRESS}__g1`;
      expect(await stored(table)).toEqual([
         {
            id: "1",
            n10: "10",
            created_at: "0001-01-01 00:00:00",
            seen_at: "1970-01-01 00:00:00+00",
            big: "1",
         },
         {
            id: "2",
            n10: "20",
            created_at: "9999-12-31 23:59:59.999999",
            seen_at: "2026-01-01 00:00:00.123456+00",
            big: "1",
         },
         {
            id: "3",
            n10: "30",
            created_at: "1969-12-31 23:59:59.5",
            seen_at: "1969-12-31 23:59:59.5+00",
            big: "1",
         },
         {
            id: "4",
            n10: null,
            created_at: null,
            seen_at: null,
            big: "1",
         },
      ]);
      expect(await columnTypes(table)).toEqual(
         DESCRIBED.map((c) => ({
            column_name: c.name,
            data_type: c.duckdbType,
         })),
      );
      expect(built.entry.schema?.map((c) => c.name)).toEqual(
         DESCRIBED.map((c) => c.name),
      );
   });

   it("stores a NUMBER(38,0) as BIGINT, exact past 2^53 and at its limits, and refuses a value past them, writing nothing", async () => {
      const row = (big: string, witness = "NULL") =>
         `(1, 1, 0, 0, NULL, NULL, NULL, ${big}, ${witness})`;
      const built = await build(
         planned(),
         1,
         context(
            () =>
               delivered(
                  [
                     "9007199254740993",
                     "9223372036854775807",
                     "-9223372036854775808",
                  ]
                     .map((v) => row(v))
                     .join(", "),
               ),
            [],
         ),
      );
      expect(built.failure).toBeUndefined();
      const table = `${ADDRESS}__g1`;
      expect(
         (
            await lake.query(
               `SELECT big::VARCHAR AS big FROM lake.main.${table} ORDER BY big`,
            )
         ).map((r) => r.big),
      ).toEqual([
         "-9223372036854775808",
         "9007199254740993",
         "9223372036854775807",
      ]);
      expect((await columnTypes(table)).at(-1)).toEqual({
         column_name: "big",
         data_type: "BIGINT",
      });
      lake.restore();
      lake = await fileLake();
      const failed = await build(
         planned(),
         1,
         context(
            () =>
               delivered(
                  row(
                     "9223372036854775808",
                     "'NUMBER(38,0)[SB16] 9223372036854775808'",
                  ),
               ),
            [],
         ),
      );
      expect(failed.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         retryable: false,
         reason:
            "events_extract.big holds 9223372036854775808 on sf, a NUMBER(38,0) past the signed 64-bit range; the extract stores it as a BIGINT",
      });
      expect(await tableCount(table)).toEqual([{ n: "0" }]);
   });

   it("fails a column whose described type does not hold what arrived, or an exact type that arrived as a float, writing nothing", async () => {
      const cases: [string, string[], ExtractDescribedColumn[], string][] = [
         [
            "(1, 10, 0, 0, NULL, NULL, NULL, 1, NULL)",
            [
               "DECIMAL(38,0)",
               "DOUBLE",
               "DECIMAL(18,0)",
               "DECIMAL(18,0)",
               "DECIMAL(38,0)",
            ],
            DESCRIBED,
            "events_extract.n10 arrived through the Snowflake passthrough as DOUBLE, which does not match the schema of its read: BIGINT does not hold its value",
         ],
         [
            "(1.234, 10, 0, 0, NULL, NULL, NULL, 1, NULL)",
            [
               "DECIMAL(38,3)",
               "DECIMAL(10,0)",
               "DECIMAL(18,0)",
               "DECIMAL(18,0)",
               "DECIMAL(38,0)",
            ],
            [
               column("id", "NUMBER(12,2)", "DECIMAL(12,2)"),
               ...DESCRIBED.slice(1),
            ],
            "events_extract.id arrived through the Snowflake passthrough as DECIMAL(38,3), which does not match the schema of its read: DECIMAL(12,2) does not hold its value",
         ],
      ];
      for (const [rows, types, described, reason] of cases) {
         const failed = await build(
            planned(),
            1,
            context(() => delivered(rows, types), [], described),
         );
         expect(failed.failure?.reason).toContain(reason);
         expect(failed.failure?.retryable).toBe(false);
         expect(await tableCount(`${ADDRESS}__g1`)).toEqual([{ n: "0" }]);
      }
   });

   it("fails extract-precision-lost on a value past the microsecond, or a TZ instant outside years 1 to 9999, writing nothing", async () => {
      const cases: [string, string][] = [
         [
            `(1, 1, 0, 0, 'TIMESTAMP_NTZ(9)[SB16] 1970-01-01 00:00:00.000000007', NULL, NULL, 1, NULL)`,
            "events_extract.created_at holds 1970-01-01 00:00:00.000000007 on sf, a TIMESTAMP_NTZ(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
         ],
         [
            `(1, 1, 0, 253402318800000000, NULL, NULL, 'TIMESTAMP_TZ(9)[SB16] 9999-12-31 23:00:00.000000000 -05:00', 1, NULL)`,
            "events_extract.seen_at holds 9999-12-31 23:00:00.000000000 -05:00 on sf, a TIMESTAMP_TZ(9) whose instant falls outside years 1 to 9999; the extract stores timestamps in years 1 to 9999",
         ],
      ];
      for (const [rows, reason] of cases) {
         const failed = await build(
            planned(),
            1,
            context(() => delivered(rows), []),
         );
         expect(failed.failure).toMatchObject({
            code: "extract_finding",
            extractFinding: { code: "extract-precision-lost" },
            retryable: false,
            reason,
         });
         expect(await tableCount(`${ADDRESS}__g1`)).toEqual([{ n: "0" }]);
      }
   });

   it("fails a timestamp the passthrough delivers as anything but an integer of 18 digits", async () => {
      const failed = await build(
         planned(),
         1,
         context(
            () =>
               delivered(`(1, 1, 1.5, 0, NULL, NULL, NULL, 1, NULL)`, [
                  "DECIMAL(38,0)",
                  "DECIMAL(10,0)",
                  "DOUBLE",
                  "DECIMAL(18,0)",
                  "DECIMAL(38,0)",
               ]),
            [],
         ),
      );
      expect(failed.failure?.reason).toContain(
         "events_extract.created_at arrived through the Snowflake passthrough as DOUBLE, which does not match the schema of its read: its microseconds since the epoch, in an integer of 18 digits",
      );
      expect(failed.failure?.retryable).toBe(false);
   });

   it("extends a generation with a delta bounded on the timestamp before it travels, rebuilt as the base stores it", async () => {
      const p = planned({ incremental: { watermark: "created_at" } });
      const sent: string[] = [];
      const g1 = (
         await build(
            p,
            1,
            context(
               () =>
                  delivered(
                     `(1, 1, 1767225600000000, 0, NULL, NULL, NULL, 1, NULL)`,
                  ),
               sent,
            ),
         )
      ).entry;
      expect(g1).toBeDefined();
      const delta = await build(
         p,
         2,
         context(
            // The origin answers the range from the mark on, which the
            // delta replaces whole.
            () =>
               delivered(
                  `(1, 1, 1767225600000000, 0, NULL, NULL, NULL, 1, NULL), (2, 2, 1767312000000000, 0, NULL, NULL, NULL, 1, NULL)`,
               ),
            sent,
         ),
         g1,
      );
      expect(delta.failure).toBeUndefined();
      // The bound reads the origin's timestamp, inside the read's wrap.
      const [, deltaSql] = sent;
      const inner = deltaSql.indexOf(planned().sql);
      const bound = deltaSql.indexOf(
         `"created_at"`,
         inner + planned().sql.length,
      );
      expect(inner).toBeGreaterThan(deltaSql.indexOf("DATEDIFF(MICROSECOND"));
      expect(bound).toBeGreaterThan(inner);
      expect(deltaSql.lastIndexOf(") AS q")).toBeGreaterThan(bound);
      expect(await stored(`${ADDRESS}__g1`)).toEqual([
         {
            id: "1",
            n10: "1",
            created_at: "2026-01-01 00:00:00",
            seen_at: "1970-01-01 00:00:00+00",
            big: "1",
         },
         {
            id: "2",
            n10: "2",
            created_at: "2026-01-02 00:00:00",
            seen_at: "1970-01-01 00:00:00+00",
            big: "1",
         },
      ]);
   });
});
