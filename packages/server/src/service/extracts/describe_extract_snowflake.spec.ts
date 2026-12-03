// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `describeExtractColumns` on a Snowflake origin, end to end from Malloy:
 * a model compiled against a Snowflake connection, its query's SQL and IR
 * handed to the describe.
 *
 * Recorded: the connection's executor answers from recordings (a table's
 * `DESCRIBE TABLE` for the compile; `DESCRIBE RESULT` for the describe), so
 * this runs with no account, and pins which statements the describe runs on
 * which pooled session.
 *
 * Live, when `SNOWFLAKE_TEST_ACCOUNT`, `_USER`, `_PASSWORD` and `_WAREHOUSE`
 * are set: the same describe against `SNOWFLAKE_SAMPLE_DATA`, which every
 * account shares. It runs `LIMIT 0` queries, `DESCRIBE RESULT` and
 * `INFORMATION_SCHEMA` reads only: it creates no object, not even a
 * temporary view (no `.sql()` source, whose schema read would make one).
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { buildSnowflakeConnection } from "../snowflake_connection";
import { fakeSnowflake } from "../../test_helpers/fake_snowflake";
import {
   describeExtractColumns,
   type ExtractDescription,
   extractQueryOf,
} from "./describe_extract";

type Rows = Record<string, unknown>[];

/** A `DESCRIBE RESULT` (or `DESCRIBE TABLE`) row. */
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

/**
 * A Snowflake connection whose schema reads answer `TABLE`, and whose pool
 * hands the describe a snowflake-sdk session answering `DESCRIBE RESULT
 * '<id>'` with `result` (and the canary's description with `canary`), and
 * `INFORMATION_SCHEMA` with each column's collation in `TABLE`. Each
 * statement is recorded with its session's number and its options.
 */
function recordedSnowflake(result: Rows, canary: Rows) {
   const connection = fakeSnowflake(() => [], TABLE);
   const executor = (connection as unknown as { executor: object }).executor;
   const statements: {
      session: number;
      sql: string;
      parameters?: Record<string, unknown>;
      describeOnly?: boolean;
   }[] = [];
   const initialized: number[] = [];
   const ran = new Map<string, string>();
   let sessions = 0;
   const sdkSession = (session: number) => ({
      session,
      execute(options: {
         sqlText: string;
         parameters?: Record<string, unknown>;
         describeOnly?: boolean;
         complete: (
            err: Error | undefined,
            stmt: { getQueryId(): string },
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
         ran.set(id, sql);
         const described = /^DESCRIBE RESULT '([^']+)'$/.exec(sql);
         const rows: Rows = described
            ? (ran.get(described[1]) ?? "").includes(`COLLATE 'en-ci' AS "c"`)
               ? canary
               : result
            : /INFORMATION_SCHEMA/.test(sql)
              ? TABLE.map((c) => ({
                   column: c.name,
                   collation: /COLLATE '([^']+)'/.exec(c.type)?.[1] ?? null,
                   table_type: "BASE TABLE",
                }))
              : [];
         queueMicrotask(() =>
            options.complete(undefined, { getQueryId: () => id }, rows),
         );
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
   result: Rows,
   canary: Rows = [row("c", "VARCHAR(1) COLLATE 'en-ci'")],
   exactCompare: string[] = [],
) {
   const sf = recordedSnowflake(result, canary);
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
   return { ...sf, d, sql: prepared.getPreparedResult().sql };
}

function typesOf(d: ExtractDescription): Record<string, string | undefined> {
   return Object.fromEntries(d.columns.map((c) => [c.name, c.duckdbType]));
}

describe("describeExtractColumns on Snowflake (recorded)", () => {
   it("describes Malloy's compiled query on one initialized session, one statement each, by its own query id", async () => {
      const { d, statements, initialized, sql } = await describeRecorded(
         "projection",
         TABLE,
      );
      expect(initialized).toEqual([1]);
      expect(statements.every((s) => s.session === 1)).toBe(true);
      expect(statements[0].sql).toBe(
         `SELECT * FROM (\n${sql.replace(/[\s;]+$/, "")}\n) LIMIT 0`,
      );
      expect(statements[0].describeOnly).toBe(true);
      expect(statements[1].sql).toBe("DESCRIBE RESULT '01b2-1'");
      // Every statement is one statement only, whatever the session says.
      for (const s of statements) {
         expect(s.parameters).toEqual({ MULTI_STATEMENT_COUNT: 1 });
      }
      expect(typesOf(d)).toEqual({
         ID: "HUGEINT",
         AMOUNT: "DECIMAL(12,2)",
         NAME: "VARCHAR",
         EMAIL: undefined,
         CREATED_AT: "TIMESTAMP",
      });
      expect(d.findings.map((f) => [f.code, f.location])).toEqual([
         [
            "extract-collation-unacknowledged",
            {
               file: "customers.malloy",
               queryName: "projection",
               column: "EMAIL",
            },
         ],
      ]);
      expect(d.findings[0].fix.map((f) => f.edits[0])).toEqual([
         {
            kind: "set_column_compare",
            queryName: "projection",
            column: "EMAIL",
            value: "exact",
         },
      ]);
   });

   it("keeps a sum's fixed scale as Snowflake types it", async () => {
      const { d } = await describeRecorded("totals", [
         row("NAME", "VARCHAR(16777216)"),
         row("total", "NUMBER(38,2)"),
      ]);
      expect(typesOf(d)).toEqual({ NAME: "VARCHAR", total: "DECIMAL(38,2)" });
      expect(d.findings).toEqual([]);
   });

   it('binds once the case-insensitive column is declared compare="exact"', async () => {
      const { d } = await describeRecorded("projection", TABLE, undefined, [
         "EMAIL",
      ]);
      expect(d.findings).toEqual([]);
      expect(typesOf(d).EMAIL).toBe("VARCHAR");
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
            O_ORDERKEY: "HUGEINT",
            O_TOTALPRICE: "DECIMAL(12,2)",
            O_ORDERSTATUS: "VARCHAR",
            O_ORDERDATE: "DATE",
            O_COMMENT: "VARCHAR",
         });
      }, 120_000);

      it("judges computed collations: ci refused, pi refused alone, a locale noted", async () => {
         const d = await describeLive("computed", ["ci_status", "pi_status"]);
         const codes = d.findings.map((f) => [f.code, f.location.column]);
         // ci is acknowledged; pi is not acknowledgeable.
         expect(codes).toEqual([
            ["extract-collation-unsupported", "pi_status"],
         ]);
         expect(d.notices.map((n) => n.path)).toEqual(["de_status"]);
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
