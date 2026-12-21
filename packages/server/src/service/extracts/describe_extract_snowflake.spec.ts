// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `describeExtractColumns` on a Snowflake origin, end to end from Malloy:
 * a model compiled against a Snowflake connection, its query's SQL and IR
 * handed to the describe.
 *
 * Recorded: the connection's executor answers from recordings (a table's
 * `DESCRIBE TABLE` for the compile; a describe-only statement's row type and
 * `INFORMATION_SCHEMA` for the describe), so this runs with no account, and
 * pins which statements the describe sends, with which options, on which
 * pooled session.
 *
 * Live, when `SNOWFLAKE_TEST_ACCOUNT`, `_USER`, `_PASSWORD` and `_WAREHOUSE`
 * are set: the same describe against `SNOWFLAKE_SAMPLE_DATA`, which every
 * account shares. It sends describe-only statements, which run nothing, and
 * `INFORMATION_SCHEMA` reads only: it creates no object, not even a
 * temporary view (no `.sql()` source, whose schema read would make one).
 *
 * One block more, gated apart (`SNOWFLAKE_TEST_CREATE_TABLES=1`, with
 * `SNOWFLAKE_TEST_DATABASE` and `_SCHEMA`), creates one table under
 * `DEFAULT_DDL_COLLATION = 'en-ci'`, and drops it, to prove a column that
 * took that default is never read as byte-wise.
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { buildSnowflakeConnection } from "../connections/snowflake_connection";
import { fakeSnowflake } from "../../test_helpers/fake_snowflake";
import { extractDescribeRequestOf } from "./describe_request";
import { matchingRequest, relayedDescription } from "./proxy_describe";
import {
   describerRelayTable,
   describeExtractColumns,
   type ExtractDescription,
} from "./describe_extract";
import { extractQueryOf } from "../../test_helpers/extract_query";

type Rows = Record<string, unknown>[];

/** A `DESCRIBE TABLE` row, which Malloy's compile reads. */
const row = (name: string, type: string) => ({ name, type, kind: "COLUMN" });

const TABLE = [
   row("ID", "NUMBER(38,0)"),
   row("AMOUNT", "NUMBER(12,2)"),
   row("NAME", "VARCHAR(16777216)"),
   row("EMAIL", "VARCHAR(320) COLLATE 'en-ci'"),
   row("CREATED_AT", "TIMESTAMP_NTZ(9)"),
];

const MODEL = `
source: customers is snowflake.table('ANALYTICS.PUBLIC.CUSTOMERS')
query: projection is customers -> { select: ID, AMOUNT, NAME, EMAIL, CREATED_AT }
query: totals is customers -> { group_by: NAME; aggregate: total is AMOUNT.sum() }
`;

/** A describe-only row-type column, as snowflake-sdk reports one. */
interface RowTypeColumn {
   name: string;
   type: string;
   precision?: number;
   scale?: number;
}

/** The projection's row type, as a describe-only statement answers it. */
const PROJECTION_ROW_TYPE: RowTypeColumn[] = [
   { name: "ID", type: "fixed", precision: 38, scale: 0 },
   { name: "AMOUNT", type: "fixed", precision: 12, scale: 2 },
   { name: "NAME", type: "text", precision: 16777216 },
   { name: "EMAIL", type: "text", precision: 320 },
   { name: "CREATED_AT", type: "timestamp_ntz", precision: 0, scale: 9 },
];

/**
 * A Snowflake connection whose schema reads answer `TABLE`, and whose pool
 * hands the describe a snowflake-sdk session: a describe-only statement
 * answers `rowType` (or fails with `describeFails`), and `INFORMATION_SCHEMA`
 * answers each column's collation in `TABLE`. Each statement is recorded
 * with its session's number and its options.
 */
function recordedSnowflake(
   rowType: RowTypeColumn[],
   describeFails?: Error,
   collations?: Record<string, string | null>,
) {
   const connection = fakeSnowflake(() => [], TABLE);
   const executor = (connection as unknown as { executor: object }).executor;
   const statements: {
      session: number;
      sql: string;
      parameters?: Record<string, unknown>;
      describeOnly?: boolean;
   }[] = [];
   const initialized: number[] = [];
   let sessions = 0;
   const sdkSession = (session: number) => ({
      session,
      execute(options: {
         sqlText: string;
         parameters?: Record<string, unknown>;
         describeOnly?: boolean;
         complete: (
            err: Error | undefined,
            stmt: { getQueryId(): string; getColumns(): unknown[] },
            rows: Rows,
         ) => void;
      }) {
         const sql = options.sqlText;
         statements.push({
            session,
            sql,
            ...(options.parameters ? { parameters: options.parameters } : {}),
            ...(options.describeOnly ? { describeOnly: true } : {}),
         });
         const id = `01b2-${statements.length}`;
         const stmt = {
            getQueryId: () => id,
            getColumns: () =>
               rowType.map((c) => ({
                  getName: () => c.name,
                  getType: () => c.type,
                  getPrecision: () => c.precision ?? null,
                  getScale: () => c.scale ?? null,
               })),
         };
         queueMicrotask(() => {
            if (/INFORMATION_SCHEMA/.test(sql)) {
               options.complete(
                  undefined,
                  stmt,
                  TABLE.map((c) => ({
                     column: c.name,
                     collation:
                        collations !== undefined && c.name in collations
                           ? collations[c.name]
                           : (/COLLATE '([^']+)'/.exec(c.type)?.[1] ?? null),
                     table_type: "BASE TABLE",
                  })),
               );
            } else if (/^SHOW PARAMETERS/.test(sql)) {
               // The table's DEFAULT_DDL_COLLATION: none.
               options.complete(undefined, stmt, [
                  { key: "DEFAULT_DDL_COLLATION", value: "", level: "" },
               ]);
            } else if (options.describeOnly && describeFails) {
               options.complete(describeFails, stmt, []);
            } else {
               options.complete(undefined, stmt, []);
            }
         });
         return { cancel: () => undefined };
      },
   });
   Object.assign(executor, {
      pool_: {
         use: async <T>(run: (conn: unknown) => Promise<T>) =>
            run(sdkSession(++sessions)),
      },
      ensureSessionInitialized: async (conn: { session: number }) => {
         initialized.push(conn.session);
      },
   });
   return { connection, statements, initialized };
}

async function describeRecorded(
   query: string,
   rowType: RowTypeColumn[],
   exactCompare: string[] = [],
   describeFails?: Error,
   collations?: Record<string, string | null>,
) {
   const sf = recordedSnowflake(rowType, describeFails, collations);
   const runtime = new SingleConnectionRuntime({
      connection: sf.connection,
   } as never);
   const prepared = await runtime
      .loadModel(MODEL)
      .loadQueryByName(query)
      .getPreparedQuery();
   const d = await describeExtractColumns(
      sf.connection,
      extractQueryOf(prepared),
      {
         file: "customers.malloy",
         target: { queryName: query },
         exactCompare,
      },
   );
   return { ...sf, d, prepared, sql: prepared.getPreparedResult().sql };
}

function typesOf(d: ExtractDescription): Record<string, string | undefined> {
   return Object.fromEntries(d.columns.map((c) => [c.name, c.duckdbType]));
}

describe("describeExtractColumns on Snowflake (recorded)", () => {
   it("describes Malloy's compiled query describe-only, one statement each, on one initialized session", async () => {
      const { d, statements, initialized, sql } = await describeRecorded(
         "projection",
         PROJECTION_ROW_TYPE,
      );
      expect(initialized).toEqual([1]);
      expect(statements.every((s) => s.session === 1)).toBe(true);
      const body = sql.replace(/[\s;]+$/, "");
      expect(statements[0].sql).toBe(
         `SELECT * FROM (\n${body}\n) AS extract_describe LIMIT 0`,
      );
      expect(statements[0].describeOnly).toBe(true);
      // Then only Publisher's own catalog read: the table's collations.
      expect(statements).toHaveLength(2);
      expect(statements[1].sql).toContain("INFORMATION_SCHEMA");
      // Every statement is one statement only, whatever the session says,
      // and only a describe-only one carries the caller's text.
      for (const s of statements) {
         expect(s.parameters).toEqual({ MULTI_STATEMENT_COUNT: 1 });
         if (s.sql.includes(body)) expect(s.describeOnly).toBe(true);
      }
      expect(typesOf(d)).toEqual({
         ID: "BIGINT",
         AMOUNT: "DECIMAL(12,2)",
         NAME: undefined,
         EMAIL: undefined,
         CREATED_AT: "TIMESTAMP",
      });
      // NAME's catalog names no collation, so it is unknown until declared.
      expect(d.findings.map((f) => [f.code, f.location])).toEqual([
         [
            "extract-collation-unacknowledged",
            {
               file: "customers.malloy",
               queryName: "projection",
               column: "NAME",
            },
         ],
         [
            "extract-collation-unacknowledged",
            {
               file: "customers.malloy",
               queryName: "projection",
               column: "EMAIL",
            },
         ],
      ]);
      expect(d.findings[1].fix.map((f) => f.edits[0])).toEqual([
         {
            kind: "set_column_compare",
            queryName: "projection",
            column: "EMAIL",
            value: "exact",
         },
      ]);
   });

   it("keeps a sum's fixed scale as Snowflake types it, its group key declared exact", async () => {
      const { d } = await describeRecorded(
         "totals",
         [
            { name: "NAME", type: "text", precision: 16777216 },
            { name: "total", type: "fixed", precision: 38, scale: 2 },
         ],
         ["NAME"],
      );
      expect(typesOf(d)).toEqual({ NAME: "VARCHAR", total: "DECIMAL(38,2)" });
      expect(d.findings).toEqual([]);
   });

   it('binds once the case-insensitive column is declared compare="exact"', async () => {
      const { d } = await describeRecorded("projection", PROJECTION_ROW_TYPE, [
         "EMAIL",
         "NAME",
      ]);
      expect(d.findings).toEqual([]);
      expect(typesOf(d).EMAIL).toBe("VARCHAR");
   });

   it("relays every Snowflake finding through a publisher proxy: a template cast, a NUMBER cast, -pi and case-insensitive text", async () => {
      const { d, prepared } = await describeRecorded(
         "projection",
         [
            { name: "ID", type: "decfloat" },
            { name: "AMOUNT", type: "fixed", precision: 12, scale: 2 },
            { name: "NAME", type: "text", precision: 100 },
            { name: "EMAIL", type: "text", precision: 320 },
            { name: "CREATED_AT", type: "geography" },
         ],
         [],
         undefined,
         { NAME: "en-pi" },
      );
      expect(d.findings.map((f) => [f.code, f.location.column])).toEqual([
         ["extract-type-unmapped", "ID"],
         ["extract-collation-unsupported", "NAME"],
         ["extract-collation-unacknowledged", "EMAIL"],
         ["extract-type-unmapped", "CREATED_AT"],
      ]);
      // What the remote answers, as the proxy reads it back.
      const table = describerRelayTable();
      const answer = JSON.parse(JSON.stringify(d)) as unknown;
      const request = extractDescribeRequestOf(
         JSON.parse(JSON.stringify(extractQueryOf(prepared))),
      );
      const relayed = matchingRequest(
         relayedDescription(answer, table.comparisons),
         request,
         table,
      );
      // The relay writes each cast's note by what the cast does (its
      // family), never the remote's prose; everything else is the remote's.
      const withoutNotes = (x: ExtractDescription) =>
         JSON.parse(
            JSON.stringify(x, (k, v: unknown) =>
               k === "note" ? undefined : v,
            ),
         ) as unknown;
      expect(withoutNotes(relayed)).toEqual(withoutNotes(d));
      const notesOf = (x: ExtractDescription) =>
         x.findings.map((f) => f.fix.map((fix) => fix.note !== undefined));
      expect(notesOf(relayed)).toEqual(notesOf(d));
   });

   it("is extract-origin-unreachable when describe-only cannot describe the query, which is never run instead", async () => {
      const { d, statements, sql } = await describeRecorded(
         "projection",
         PROJECTION_ROW_TYPE,
         [],
         new Error("SQL compilation error: unsupported feature"),
      );
      expect(d.columns).toEqual([]);
      expect(d.findings.map((f) => [f.code, f.message])).toEqual([
         [
            "extract-origin-unreachable",
            "snowflake could not describe projection: SQL compilation error: unsupported feature",
         ],
      ]);
      expect(statements).toHaveLength(1);
      expect(statements[0].describeOnly).toBe(true);
      const body = sql.replace(/[\s;]+$/, "");
      for (const s of statements) {
         if (s.sql.includes(body)) expect(s.describeOnly).toBe(true);
      }
   });

   it("is unreachable, never Malloy's own types, when the connection holds no session pool", async () => {
      const connection = fakeSnowflake(() => [], TABLE);
      const runtime = new SingleConnectionRuntime({ connection } as never);
      const prepared = await runtime
         .loadModel(MODEL)
         .loadQueryByName("projection")
         .getPreparedQuery();
      const d = await describeExtractColumns(
         connection,
         extractQueryOf(prepared),
         { target: { queryName: "projection" } },
      );
      expect(d.columns).toEqual([]);
      expect(d.findings.map((f) => [f.code, f.message])).toEqual([
         [
            "extract-origin-unreachable",
            "snowflake could not describe projection: the connection holds no Snowflake session pool",
         ],
      ]);
   });
});

const LIVE =
   !!process.env.SNOWFLAKE_TEST_ACCOUNT &&
   !!process.env.SNOWFLAKE_TEST_USER &&
   !!process.env.SNOWFLAKE_TEST_PASSWORD &&
   !!process.env.SNOWFLAKE_TEST_WAREHOUSE;

const SAMPLE = "SNOWFLAKE_SAMPLE_DATA.TPCH_SF1";

const LIVE_MODEL = `
source: orders is sf.table('${SAMPLE}.ORDERS') extend {
   dimension:
      ci_status is collate!string(O_ORDERSTATUS, 'en-ci')
      pi_status is collate!string(O_ORDERSTATUS, 'en-pi')
      de_status is collate!string(O_ORDERSTATUS, 'de')
      placed_ntz is to_timestamp_ntz!timestamp(O_ORDERDATE)
      placed_ltz is to_timestamp_ltz!timestamp(O_ORDERDATE)
      placed_tz is to_timestamp_tz!timestamptz(O_ORDERDATE)
}
query: projection is orders -> {
   select: O_ORDERKEY, O_TOTALPRICE, O_ORDERSTATUS, O_ORDERDATE, O_COMMENT
   limit: 5
}
query: computed is orders -> {
   select: ci_status, pi_status, de_status, placed_ntz, placed_ltz, placed_tz
   limit: 5
}
query: totals is orders -> {
   group_by: O_ORDERPRIORITY
   aggregate: total is O_TOTALPRICE.sum(), n is count()
}
`;

describe.skipIf(!LIVE)(
   "describeExtractColumns on Snowflake (SNOWFLAKE_TEST_*, LIMIT 0 and metadata reads only)",
   () => {
      const sf = LIVE
         ? buildSnowflakeConnection("sf", {
              account: process.env.SNOWFLAKE_TEST_ACCOUNT,
              username: process.env.SNOWFLAKE_TEST_USER,
              password: process.env.SNOWFLAKE_TEST_PASSWORD,
              warehouse: process.env.SNOWFLAKE_TEST_WAREHOUSE,
           })
         : undefined;
      let runtime: SingleConnectionRuntime;

      beforeAll(() => {
         runtime = new SingleConnectionRuntime({ connection: sf } as never);
      });

      afterAll(async () => {
         await sf?.close();
      });

      async function describeLive(query: string, exactCompare: string[] = []) {
         const prepared = await runtime
            .loadModel(LIVE_MODEL)
            .loadQueryByName(query)
            .getPreparedQuery();
         return describeExtractColumns(sf!, extractQueryOf(prepared), {
            target: { queryName: query },
            exactCompare,
            timeoutMs: 60_000,
         });
      }

      it("maps the sample's NUMBER, VARCHAR and DATE columns", async () => {
         const d = await describeLive("projection");
         expect(d.findings).toEqual([]);
         expect(typesOf(d)).toEqual({
            O_ORDERKEY: "BIGINT",
            O_TOTALPRICE: "DECIMAL(12,2)",
            O_ORDERSTATUS: "VARCHAR",
            O_ORDERDATE: "DATE",
            O_COMMENT: "VARCHAR",
         });
      }, 120_000);

      it("judges every computed text column unknown, since its collation is read only from a table's catalog", async () => {
         const d = await describeLive("computed", ["ci_status", "pi_status"]);
         const codes = d.findings.map((f) => [f.code, f.location.column]);
         expect(codes).toEqual([
            ["extract-collation-unacknowledged", "de_status"],
         ]);
         expect(d.notices).toEqual([]);
         expect(typesOf(d).placed_ntz).toBe("TIMESTAMP");
         // LTZ stays a Malloy `timestamp`; TZ a `timestamptz`.
         expect(typesOf(d).placed_ltz).toBe("TIMESTAMP");
         expect(typesOf(d).placed_tz).toBe("TIMESTAMP WITH TIME ZONE");
      }, 120_000);

      it("keeps a sum's scale, and counts as an exact integer", async () => {
         const d = await describeLive("totals");
         expect(typesOf(d).total).toBe("DECIMAL(38,2)");
         expect(typesOf(d).n).toBe("BIGINT");
      }, 120_000);
   },
);

const DDL =
   LIVE &&
   !!process.env.SNOWFLAKE_TEST_DATABASE &&
   !!process.env.SNOWFLAKE_TEST_SCHEMA &&
   process.env.SNOWFLAKE_TEST_CREATE_TABLES === "1";

describe.skipIf(!DDL)(
   "a column that takes DEFAULT_DDL_COLLATION on live Snowflake (SNOWFLAKE_TEST_CREATE_TABLES=1: creates and drops one table)",
   () => {
      const database = process.env.SNOWFLAKE_TEST_DATABASE ?? "";
      const schema = process.env.SNOWFLAKE_TEST_SCHEMA ?? "";
      const table = `EXTRACT_DDL_COLLATION_${Date.now()}`;
      const fqn = `"${database}"."${schema}"."${table}"`;
      const sf = DDL
         ? buildSnowflakeConnection("sf", {
              account: process.env.SNOWFLAKE_TEST_ACCOUNT,
              username: process.env.SNOWFLAKE_TEST_USER,
              password: process.env.SNOWFLAKE_TEST_PASSWORD,
              warehouse: process.env.SNOWFLAKE_TEST_WAREHOUSE,
              database,
              schema,
           })
         : undefined;

      beforeAll(async () => {
         await sf!.runSQL(
            `CREATE TABLE ${fqn} (NAME VARCHAR) DEFAULT_DDL_COLLATION = 'en-ci'`,
         );
      });

      afterAll(async () => {
         await sf?.runSQL(`DROP TABLE IF EXISTS ${fqn}`).catch(() => undefined);
         await sf?.close();
      });

      it("never reads the column as byte-wise: equality under en-ci, or unknown", async () => {
         const runtime = new SingleConnectionRuntime({
            connection: sf,
         } as never);
         const prepared = await runtime
            .loadModel(
               `source: t is sf.table('${fqn}')\nquery: q is t -> { select: NAME }\n`,
            )
            .loadQueryByName("q")
            .getPreparedQuery();
         const d = await describeExtractColumns(sf!, extractQueryOf(prepared), {
            target: { queryName: "q" },
            timeoutMs: 60_000,
         });
         const text = d.columns[0]?.strings[0]?.comparison;
         expect(["equality", "unknown"]).toContain(text?.kind);
         expect(d.findings.map((f) => f.code)).toEqual([
            "extract-collation-unacknowledged",
         ]);
      }, 120_000);
   },
);
