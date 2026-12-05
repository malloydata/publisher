// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Snowflake's exact read of an extract: the SQL it sends Snowflake, and,
 * end to end through `buildExtracts` into a DuckLake destination on local
 * files, what the build stores from what the passthrough delivers.
 *
 * Recorded: there is no Snowflake container, so the passthrough answers
 * from recordings. The build session's `snowflake_query` is a macro that
 * answers the session checks (`SHOW PARAMETERS`) as a pinned session does,
 * and the read itself (`deps.read`) answers a DuckDB SELECT shaped as the
 * passthrough delivers Snowflake's rows: NUMBER as DECIMAL, each timestamp
 * as its microseconds in a DECIMAL(18,0), each check as VARCHAR. The read's
 * Snowflake SQL is pinned here; snowflake_origin_read.live.spec.ts runs it
 * against a real account.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { ManifestEntry } from "../domain/types";
import { buildExtracts, type ExtractBuildContext } from "./extract_build";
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
      address: ADDRESS,
      queryName: "events_extract",
      modelPath: "a.malloy",
      line: 3,
      destination: { name: "lake", schema: "main" },
      originConnection: "sf",
      originDialect: "snowflake",
      sql: `SELECT base."id" as "id", base."created_at" as "created_at", base."seen_at" as "seen_at" FROM ANALYTICS.PUBLIC.EVENTS as base`,
      columns: [
         { name: "id", type: "number" },
         { name: "created_at", type: "timestamp" },
         { name: "seen_at", type: "timestamptz" },
      ],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      ...over,
   };
}

describe("the Snowflake read's SQL", () => {
   it("sends each timestamp as its microseconds, in place, with a sub-microsecond check per timestamp", () => {
      const read = snowflakeOriginRead(planned());
      expect(read.wrap(planned().sql)).toBe(
         `SELECT q."id", ` +
            `DATE_PART(EPOCH_MICROSECOND, q."created_at")::NUMBER(18,0) AS "created_at", ` +
            `DATE_PART(EPOCH_MICROSECOND, q."seen_at")::NUMBER(18,0) AS "seen_at", ` +
            `IFF(MOD(DATE_PART(NANOSECOND, q."created_at"), 1000) <> 0, 0, 1) AS "__publisher_sub_us_0", ` +
            `IFF(MOD(DATE_PART(NANOSECOND, q."seen_at"), 1000) <> 0, 0, 1) AS "__publisher_sub_us_1", ` +
            `IFF(MOD(DATE_PART(NANOSECOND, q."created_at"), 1000) <> 0, SYSTEM$TYPEOF(q."created_at") || ' ' || TO_VARCHAR(q."created_at", 'YYYY-MM-DD HH24:MI:SS.FF9'), NULL) AS "__publisher_sub_us_value_0", ` +
            `IFF(MOD(DATE_PART(NANOSECOND, q."seen_at"), 1000) <> 0, SYSTEM$TYPEOF(q."seen_at") || ' ' || TO_VARCHAR(q."seen_at", 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'), NULL) AS "__publisher_sub_us_value_1" ` +
            `FROM (\n${planned().sql}\n) AS q`,
      );
      expect(read.witnesses).toEqual({
         __publisher_sub_us_0: "__publisher_sub_us_value_0",
         __publisher_sub_us_1: "__publisher_sub_us_value_1",
      });
      expect(read.checks).toEqual([
         "__publisher_sub_us_0",
         "__publisher_sub_us_1",
      ]);
   });

   it("is the extract's SQL as it is when it has no timestamp, and is production's read for snowflake", () => {
      const p = planned({ columns: [{ name: "id", type: "number" }] });
      const read = originReadFor("snowflake", p);
      expect(read.wrap(p.sql)).toBe(p.sql);
      expect(read.checks).toEqual([]);
      expect(read.select).toBeUndefined();
   });

   it("rebuilds only the timestamps, passing every other column through: checks, witnesses and a column a build adds around the read", async () => {
      const read = snowflakeOriginRead(planned());
      const session = new DuckDBConnection("sf_select", ":memory:");
      try {
         const delivered = `SELECT 7::DECIMAL(38,0) AS "id", 0::DECIMAL(18,0) AS "created_at", 0::DECIMAL(18,0) AS "seen_at", 1::DECIMAL(1,0) AS "__publisher_sub_us_0", 1::DECIMAL(1,0) AS "__publisher_sub_us_1", NULL::VARCHAR AS "__publisher_sub_us_value_0", NULL::VARCHAR AS "__publisher_sub_us_value_1", COUNT(*) OVER () AS "__publisher_total"`;
         const rows = (
            await session.runSQL(
               `SELECT COLUMNS(*)::VARCHAR FROM (${read.select!(delivered)})`,
            )
         ).rows;
         expect(rows).toEqual([
            {
               id: "7",
               created_at: "1970-01-01 00:00:00",
               seen_at: "1970-01-01 00:00:00+00",
               __publisher_sub_us_0: "1",
               __publisher_sub_us_1: "1",
               __publisher_sub_us_value_0: null,
               __publisher_sub_us_value_1: null,
               __publisher_total: "1",
            },
         ]);
      } finally {
         await session.close();
      }
   });

   it("wraps a delta's bounded SQL as it wraps the plan's, so the bound compares the origin's timestamp", () => {
      const read = snowflakeOriginRead(planned());
      const bounded = `SELECT * FROM (${planned().sql}) d WHERE d."created_at" > X`;
      expect(read.wrap(bounded)).toBe(
         read.wrap(planned().sql).replace(planned().sql, bounded),
      );
   });

   it("reads a flagged check's witness, its type and value, into extract-precision-lost, fixed by a cast of that kind to microseconds", () => {
      const read = snowflakeOriginRead(planned());
      const findings = read.findings({
         __publisher_sub_us_0: 0,
         __publisher_sub_us_value_0:
            "TIMESTAMP_LTZ(9)[SB16] 2026-01-01 00:00:00.000000001",
         __publisher_sub_us_1: 1,
         __publisher_sub_us_value_1: null,
      });
      expect(findings).toEqual([
         {
            code: "extract-precision-lost",
            severity: "error",
            location: {
               file: "a.malloy",
               line: 3,
               queryName: "events_extract",
               column: "created_at",
            },
            message:
               "events_extract.created_at holds 2026-01-01 00:00:00.000000001 on sf, a TIMESTAMP_LTZ(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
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
      ]);
      // A DATETIME is an NTZ; a TZ keeps its kind; a type it cannot read
      // falls back to the column's Malloy type.
      const kinds = [
         ["DATETIME[SB16] 2026-01-01 00:00:00.000000001", 0],
         ["TIMESTAMP_TZ(9)[SB16] 2026-01-01 00:00:00.000000001 +02:00", 1],
         ["garbled", 1],
      ] as const;
      expect(
         kinds.map(([v, i]) => {
            const [f] = read.findings({
               [`__publisher_sub_us_${i}`]: 0,
               [`__publisher_sub_us_value_${i}`]: v,
            });
            return f.fix[0].edits[0].expression;
         }),
      ).toEqual([
         'created_at::"TIMESTAMP_NTZ(6)"',
         'seen_at::"TIMESTAMP_TZ(6)"',
         'seen_at::"TIMESTAMP_TZ(6)"',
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

   /** What the passthrough delivers for the read: `rows` as DuckDB VALUES. */
   const delivered = (
      rows: string,
      types = ["DECIMAL(38,0)", "DECIMAL(18,0)", "DECIMAL(18,0)"],
   ) =>
      `SELECT CAST(id AS ${types[0]}) AS "id", CAST(c AS ${types[1]}) AS "created_at", CAST(s AS ${types[2]}) AS "seen_at", ` +
      `CAST(CASE WHEN k0 IS NULL THEN 1 ELSE 0 END AS DECIMAL(1,0)) AS "__publisher_sub_us_0", ` +
      `CAST(CASE WHEN k1 IS NULL THEN 1 ELSE 0 END AS DECIMAL(1,0)) AS "__publisher_sub_us_1", ` +
      `CAST(k0 AS VARCHAR) AS "__publisher_sub_us_value_0", CAST(k1 AS VARCHAR) AS "__publisher_sub_us_value_1" ` +
      `FROM (VALUES ${rows}) t(id, c, s, k0, k1)`;

   /** The build's Snowflake origin: each read records its SQL and answers `answer`. */
   function context(answer: (sql: string) => string, sent: string[]) {
      const deps: BuildSessionDeps = {
         federate: async (session) => {
            // The session checks read back a pinned session.
            await session.runSQL(
               `CREATE TEMP MACRO snowflake_query(q, s) AS TABLE SELECT * FROM (VALUES ('TIMEZONE', 'UTC'), ('WEEK_START', '7')) t(key, value)`,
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
         `SELECT id::VARCHAR AS id, created_at::VARCHAR AS created_at, seen_at::VARCHAR AS seen_at FROM lake.main.${table} ORDER BY id`,
      );

   const columnTypes = (table: string) =>
      lake.query(
         `SELECT column_name, data_type FROM duckdb_columns() WHERE database_name = '${lake.name}' AND table_name = '${table}' ORDER BY column_index`,
      );

   it("stores every timestamp exactly across Snowflake's range, an LTZ or NTZ as a TIMESTAMP and a TZ as its instant, and drops the checks", async () => {
      const sent: string[] = [];
      // Year 1, year 9999 at its last microsecond, and NULLs: outside what a
      // nanosecond timestamp holds.
      const rows = `(1, -62135596800000000, 0, NULL, NULL), (2, 253402300799999999, 1767225600123456, NULL, NULL), (3, NULL, NULL, NULL, NULL)`;
      const built = await build(
         planned(),
         1,
         context(() => delivered(rows), sent),
      );
      expect(built.failure).toBeUndefined();
      expect(sent).toEqual([
         snowflakeOriginRead(planned()).wrap(planned().sql),
      ]);
      const table = `${ADDRESS}__g1`;
      expect(await stored(table)).toEqual([
         {
            id: "1",
            created_at: "0001-01-01 00:00:00",
            seen_at: "1970-01-01 00:00:00+00",
         },
         {
            id: "2",
            created_at: "9999-12-31 23:59:59.999999",
            seen_at: "2026-01-01 00:00:00.123456+00",
         },
         { id: "3", created_at: null, seen_at: null },
      ]);
      expect(await columnTypes(table)).toEqual([
         {
            column_name: "id",
            data_type: "DECIMAL(38,0)",
         },
         { column_name: "created_at", data_type: "TIMESTAMP" },
         { column_name: "seen_at", data_type: "TIMESTAMP WITH TIME ZONE" },
      ]);
      expect(built.entry.schema?.map((c) => c.name)).toEqual([
         "id",
         "created_at",
         "seen_at",
      ]);
   });

   it("copies a NUMBER(38,0) exactly past 2^53 and at its maximum, stored as DECIMAL(38,0)", async () => {
      const max = "9".repeat(38);
      const rows = `(9007199254740993, 0, 0, NULL, NULL), (${max}, 0, 0, NULL, NULL), (-${max}, 0, 0, NULL, NULL)`;
      const built = await build(
         planned(),
         1,
         context(() => delivered(rows), []),
      );
      expect(built.failure).toBeUndefined();
      const table = `${ADDRESS}__g1`;
      expect((await stored(table)).map((r) => r.id)).toEqual([
         `-${max}`,
         "9007199254740993",
         max,
      ]);
      expect((await columnTypes(table))[0]).toEqual({
         column_name: "id",
         data_type: "DECIMAL(38,0)",
      });
   });

   it("fails extract-precision-lost on a value past the microsecond, writing nothing", async () => {
      const rows = `(1, 0, 0, 'TIMESTAMP_NTZ(9)[SB16] 1970-01-01 00:00:00.000000007', NULL)`;
      const failed = await build(
         planned(),
         1,
         context(() => delivered(rows), []),
      );
      expect(failed.failure).toMatchObject({
         code: "extract-precision-lost",
         retryable: false,
         reason:
            "events_extract.created_at holds 1970-01-01 00:00:00.000000007 on sf, a TIMESTAMP_NTZ(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
      });
      expect(
         await lake.query(
            `SELECT count(*) AS n FROM duckdb_tables() WHERE database_name = '${lake.name}' AND table_name = '${ADDRESS}__g1'`,
         ),
      ).toEqual([{ n: "0" }]);
   });

   it("fails a timestamp the passthrough delivers as anything but an integer of 18 digits", async () => {
      const rows = `(1, 1.5, 0, NULL, NULL)`;
      const failed = await build(
         planned(),
         1,
         context(
            () => delivered(rows, ["DECIMAL(38,0)", "DOUBLE", "DECIMAL(18,0)"]),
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
               () => delivered(`(1, 1767225600000000, 0, NULL, NULL)`),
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
                  `(1, 1767225600000000, 0, NULL, NULL), (2, 1767312000000000, 0, NULL, NULL)`,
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
      const epoch = deltaSql.indexOf("DATE_PART(EPOCH_MICROSECOND");
      expect(inner).toBeGreaterThan(epoch);
      expect(bound).toBeGreaterThan(inner);
      expect(deltaSql.lastIndexOf(") AS q")).toBeGreaterThan(bound);
      expect(await stored(`${ADDRESS}__g1`)).toEqual([
         {
            id: "1",
            created_at: "2026-01-01 00:00:00",
            seen_at: "1970-01-01 00:00:00+00",
         },
         {
            id: "2",
            created_at: "2026-01-02 00:00:00",
            seen_at: "1970-01-01 00:00:00+00",
         },
      ]);
   });
});
