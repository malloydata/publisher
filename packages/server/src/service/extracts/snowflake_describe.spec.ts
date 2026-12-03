// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Snowflake describe over recorded `DESCRIBE RESULT` and
 * `INFORMATION_SCHEMA` outputs, with no warehouse: the type mapping, the
 * collation judgement, and which reads a describe makes.
 *
 * The recorded rows are in the shape Snowflake's `DESCRIBE RESULT` answers
 * (lower-case `name`, `type`, `kind`, `null?`, …; a type written as
 * `NUMBER(38,0)`, `TIMESTAMP_NTZ(9)`, `VARCHAR(16777216) COLLATE 'en-ci'`).
 * `describe_extract_snowflake.spec.ts` runs the same against a live
 * account when one is configured.
 */

import { describe, expect, it } from "bun:test";
import type { ExtractColumnShape } from "../governance/ir/extract_query_shape";
import { DescribeDeadline, DescribeTimeoutError } from "./describe_timeout";
import { judgeExtractColumns, columnsToInferExact } from "./extract_types";
import {
   describeSnowflakeColumns,
   parseSnowflakeType,
   SNOWFLAKE_COLLATION_CANARY_SQL,
   snowflakeDescribeSql,
   stricterComparison,
   type SnowflakeDescribeSession,
   snowflakeCollationComparison,
   snowflakeOriginType,
} from "./snowflake_describe";

/** A `DESCRIBE RESULT` row as Snowflake answers it. */
function described(name: string, type: string): Record<string, unknown> {
   return {
      name,
      type,
      kind: "COLUMN",
      "null?": "Y",
      default: null,
      "primary key": "N",
      "unique key": "N",
      check: null,
      expression: null,
      comment: null,
      "policy name": null,
      "privacy domain": null,
   };
}

/**
 * A session answering from recordings: each statement it runs is kept with
 * the query id it answers, `DESCRIBE RESULT '<id>'` answers the description
 * of the statement with that id, and an INFORMATION_SCHEMA read answers
 * `catalog`. With `describeOnly: "fails"`, a describe-only statement's
 * description fails, as an account might answer it, and the describe falls
 * back to running the statement.
 */
function recorded(opts: {
   result: Record<string, unknown>[];
   canary?: Record<string, unknown>[] | Error;
   catalog?: (
      sql: string,
      binds: readonly string[],
   ) => Record<string, unknown>[] | Error;
   fail?: Error;
   describeOnly?: "fails";
}): SnowflakeDescribeSession & {
   statements: {
      sql: string;
      binds?: readonly string[];
      timeoutMs: number;
      describeOnly?: boolean;
   }[];
} {
   const statements: {
      sql: string;
      binds?: readonly string[];
      timeoutMs: number;
      describeOnly?: boolean;
   }[] = [];
   const ran = new Map<string, { kind: "query" | "canary"; only: boolean }>();
   return {
      statements,
      async query(sql, binds, timeoutMs, describeOnly) {
         statements.push({
            sql,
            ...(binds ? { binds } : {}),
            timeoutMs,
            ...(describeOnly ? { describeOnly } : {}),
         });
         const queryId = `01b2-${statements.length}`;
         if (sql === SNOWFLAKE_COLLATION_CANARY_SQL) {
            if (opts.canary instanceof Error) throw opts.canary;
            ran.set(queryId, { kind: "canary", only: !!describeOnly });
            return { rows: [], queryId };
         }
         const d = /^DESCRIBE RESULT '([^']+)'$/.exec(sql);
         if (d) {
            const of = ran.get(d[1]);
            if (!of) throw new Error(`no query ${d[1]}`);
            if (of.only && opts.describeOnly === "fails") {
               throw new Error("Statement not found");
            }
            if (of.kind === "canary") {
               return {
                  rows: (opts.canary as
                     | Record<string, unknown>[]
                     | undefined) ?? [described("c", "VARCHAR(1)")],
                  queryId,
               };
            }
            return { rows: opts.result, queryId };
         }
         if (/INFORMATION_SCHEMA/.test(sql)) {
            const r = opts.catalog?.(sql, binds ?? []) ?? [];
            if (r instanceof Error) throw r;
            return { rows: r, queryId };
         }
         if (opts.fail) throw opts.fail;
         ran.set(queryId, { kind: "query", only: !!describeOnly });
         return { rows: [], queryId };
      },
   };
}

const CANARY_PASSES = [described("c", "VARCHAR(1) COLLATE 'en-ci'")];
const SQL = `SELECT base."name" as "name" FROM ANALYTICS.PUBLIC.CUSTOMERS as base;`;
const deadline = () => new DescribeDeadline(5_000);
const noShapes = new Map<string, ExtractColumnShape>();

describe("parseSnowflakeType", () => {
   it("splits a described type into its name, arguments and collation", () => {
      expect(parseSnowflakeType("NUMBER(38,0)")).toEqual({
         base: "NUMBER",
         args: ["38", "0"],
      });
      expect(parseSnowflakeType("VARCHAR(16777216) COLLATE 'en-ci'")).toEqual({
         base: "VARCHAR",
         args: ["16777216"],
         collation: "en-ci",
      });
      expect(parseSnowflakeType("VARCHAR COLLATE 'utf8'")).toEqual({
         base: "VARCHAR",
         args: [],
         collation: "utf8",
      });
      expect(parseSnowflakeType("DOUBLE PRECISION")).toEqual({
         base: "DOUBLE PRECISION",
         args: [],
      });
      expect(parseSnowflakeType("ARRAY(NUMBER(38,0))")).toEqual({
         base: "ARRAY",
         args: ["NUMBER(38,0)"],
      });
      expect(parseSnowflakeType("VECTOR(FLOAT, 256)")).toEqual({
         base: "VECTOR",
         args: ["FLOAT", "256"],
      });
      expect(parseSnowflakeType("timestamp_tz(3)")).toEqual({
         base: "TIMESTAMP_TZ",
         args: ["3"],
      });
   });

   it("does not parse a COLLATE it cannot read, so a collation is never lost", () => {
      expect(parseSnowflakeType("VARCHAR(10) COLLATE en-ci")).toBeUndefined();
      expect(parseSnowflakeType("NUMBER(38")).toBeUndefined();
   });
});

describe("snowflakeCollationComparison", () => {
   it.each([
      [null, { kind: "bytewise" }],
      ["", { kind: "bytewise" }],
      ["utf8", { kind: "bytewise" }],
      ["en", { kind: "order", collation: "the collation 'en'" }],
      ["en-cs", { kind: "order", collation: "the collation 'en-cs'" }],
      [
         "de-cs-as-fu",
         { kind: "order", collation: "the collation 'de-cs-as-fu'" },
      ],
      ["en_US", { kind: "order", collation: "the collation 'en_US'" }],
   ] as const)("%p compares %p", (spec, expected) => {
      expect(snowflakeCollationComparison(spec)).toEqual(expected);
   });

   it("names each axis that changes equality: case, accent, spaces", () => {
      expect(snowflakeCollationComparison("en-ci")).toEqual({
         kind: "equality",
         reason: "compares under the collation 'en-ci' (case-insensitive)",
         axes: ["case"],
      });
      expect(snowflakeCollationComparison("upper")).toMatchObject({
         kind: "equality",
         axes: ["case"],
      });
      expect(snowflakeCollationComparison("utf8-lower")).toMatchObject({
         kind: "equality",
         axes: ["case"],
      });
      expect(snowflakeCollationComparison("fr-ci-ai")).toEqual({
         kind: "equality",
         reason:
            "compares under the collation 'fr-ci-ai' (case-insensitive, accent-insensitive)",
         axes: ["case", "accent"],
      });
      expect(snowflakeCollationComparison("en-rtrim")).toMatchObject({
         axes: ["trailing spaces"],
      });
      expect(snowflakeCollationComparison("ltrim")).toMatchObject({
         axes: ["leading spaces"],
      });
      expect(snowflakeCollationComparison("en-ci-trim")).toMatchObject({
         axes: ["case", "leading spaces", "trailing spaces"],
      });
   });

   it("refuses punctuation-insensitivity, which no compare= value acknowledges (design §7, Q-O)", () => {
      expect(snowflakeCollationComparison("en-pi")).toEqual({
         kind: "unsupported",
         collation: "en-pi",
      });
      expect(snowflakeCollationComparison("en-ci-pi")).toMatchObject({
         kind: "unsupported",
      });
   });

   it("reads a specifier it does not know as unknown, never as byte-wise", () => {
      expect(snowflakeCollationComparison("en-xx")).toEqual({
         kind: "unknown",
         reason:
            "its collation 'en-xx' names 'xx', which this describe does not know",
      });
   });
});

describe("snowflakeOriginType", () => {
   const bytewise = () => ({ kind: "bytewise" }) as const;

   /** The mapping table, as the PR states it. */
   it.each([
      ["NUMBER(38,0)", "HUGEINT"],
      ["NUMBER(19,0)", "HUGEINT"],
      ["NUMBER(18,0)", "BIGINT"],
      ["NUMBER(1,0)", "BIGINT"],
      ["NUMBER(12,2)", "DECIMAL(12,2)"],
      ["NUMBER(38,37)", "DECIMAL(38,37)"],
      ["FLOAT", "DOUBLE"],
      ["BOOLEAN", "BOOLEAN"],
      ["DATE", "DATE"],
      ["VARCHAR(16777216)", "VARCHAR"],
      ["VARCHAR(1)", "VARCHAR"],
      ["TIMESTAMP_NTZ(9)", "TIMESTAMP"],
      ["TIMESTAMP_NTZ(6)", "TIMESTAMP"],
      ["TIMESTAMP_NTZ(0)", "TIMESTAMP"],
      ["TIMESTAMP_LTZ(9)", "TIMESTAMP"],
      ["TIMESTAMP_TZ(3)", "TIMESTAMP WITH TIME ZONE"],
   ])("maps %s to %s", (origin, duckdb) => {
      const t = snowflakeOriginType(origin, bytewise);
      expect(t).toMatchObject({ kind: "scalar", origin, duckdb });
   });

   it("gives text its comparison from the collation its description names", () => {
      expect(
         snowflakeOriginType("VARCHAR(10) COLLATE 'en-ci'", (c) =>
            snowflakeCollationComparison(c),
         ),
      ).toEqual({
         kind: "scalar",
         origin: "VARCHAR(10) COLLATE 'en-ci'",
         duckdb: "VARCHAR",
         text: {
            kind: "equality",
            reason: "compares under the collation 'en-ci' (case-insensitive)",
            axes: ["case"],
         },
      });
   });

   it.each([
      ["VARIANT", '::"VARCHAR"', undefined],
      ["OBJECT", '::"VARCHAR"', undefined],
      ["ARRAY", '::"VARCHAR"', undefined],
      ["ARRAY(NUMBER(38,0))", '::"VARCHAR"', undefined],
      ["MAP(VARCHAR(16777216), NUMBER(38,0))", '::"VARCHAR"', undefined],
      ["GEOGRAPHY", "st_aswkt", "st_aswkt!string({})"],
      ["GEOMETRY", "st_aswkt", "st_aswkt!string({})"],
      ["BINARY(8388608)", "to_varchar", "to_varchar!string({}, 'HEX')"],
      ["TIME(9)", "to_varchar", "to_varchar!string({}, 'HH24:MI:SS.FF9')"],
      ["DECFLOAT(38)", '::"NUMBER(38,9)"', undefined],
   ])("refuses %s with a cast fix", (origin, cast, template) => {
      const t = snowflakeOriginType(origin, bytewise);
      expect(t.kind).toBe("unmapped");
      if (t.kind !== "unmapped") return;
      expect(t.fix?.cast).toBe(cast);
      expect(t.fix?.template).toBe(template);
      expect(t.fix?.changesValues).toBe(true);
   });

   it("refuses a VECTOR with no fix, since no cast is known to apply", () => {
      expect(snowflakeOriginType("VECTOR(FLOAT, 3)", bytewise)).toEqual({
         kind: "unmapped",
         origin: "VECTOR(FLOAT, 3)",
      });
   });
});

describe("describeSnowflakeColumns", () => {
   const RESULT = [
      described("id", "NUMBER(38,0)"),
      described("amount", "NUMBER(12,2)"),
      described("score", "FLOAT"),
      described("active", "BOOLEAN"),
      described("signup", "DATE"),
      described("created_at", "TIMESTAMP_NTZ(9)"),
      described("seen_at", "TIMESTAMP_LTZ(9)"),
      described("paid_at", "TIMESTAMP_TZ(9)"),
      described("name", "VARCHAR(16777216)"),
      described("email", "VARCHAR(16777216) COLLATE 'en-ci'"),
      described("payload", "VARIANT"),
      described("area", "GEOGRAPHY"),
   ];

   it("describes each statement by its own query id, describe-only, every statement within the time left", async () => {
      const session = recorded({ result: RESULT, canary: CANARY_PASSES });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         noShapes,
         deadline(),
      );
      expect(
         session.statements.map((s) => [s.sql, s.describeOnly ?? false]),
      ).toEqual([
         [
            `SELECT * FROM (\nSELECT base."name" as "name" FROM ANALYTICS.PUBLIC.CUSTOMERS as base\n) LIMIT 0`,
            true,
         ],
         ["DESCRIBE RESULT '01b2-1'", false],
         [SNOWFLAKE_COLLATION_CANARY_SQL, true],
         ["DESCRIBE RESULT '01b2-3'", false],
      ]);
      for (const s of session.statements) {
         expect(s.timeoutMs).toBeGreaterThan(0);
         expect(s.timeoutMs).toBeLessThanOrEqual(5_000);
      }
      const judged = judgeExtractColumns(cols, {
         connectionName: "sf",
         target: { queryName: "q" },
         exactCompare: ["email"],
      });
      expect(
         Object.fromEntries(judged.columns.map((c) => [c.name, c.duckdbType])),
      ).toEqual({
         id: "HUGEINT",
         amount: "DECIMAL(12,2)",
         score: "DOUBLE",
         active: "BOOLEAN",
         signup: "DATE",
         created_at: "TIMESTAMP",
         seen_at: "TIMESTAMP",
         paid_at: "TIMESTAMP WITH TIME ZONE",
         name: "VARCHAR",
         email: "VARCHAR",
         payload: undefined,
         area: undefined,
      });
      expect(judged.findings.map((f) => [f.code, f.location.column])).toEqual([
         ["extract-type-unmapped", "payload"],
         ["extract-type-unmapped", "area"],
      ]);
      const area = judged.findings[1];
      expect(area.message).toBe(
         "q.area is GEOGRAPHY on sf; no DuckDB type holds it exactly",
      );
      expect(area.fix[0].edits[0]).toEqual({
         kind: "set_query_column",
         queryName: "q",
         column: "area",
         expression: "st_aswkt!string(area)",
      });
   });

   it('refuses a case-insensitive column until it is declared compare="exact", and infers exact for it when rewritten', async () => {
      const session = recorded({ result: RESULT, canary: CANARY_PASSES });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         noShapes,
         deadline(),
      );
      const judged = judgeExtractColumns(cols, {
         connectionName: "sf",
         target: { queryName: "q" },
         exactCompare: [],
      });
      const email = judged.findings.find((f) => f.location.column === "email");
      expect(email?.code).toBe("extract-collation-unacknowledged");
      expect(email?.message).toBe(
         `q.email compares under the collation 'en-ci' (case-insensitive) on sf, so 'Acme' = 'ACME' may hold there; the stored copy compares exactly, where 'Acme' != 'ACME'. Declare #(column) compare="exact" on email to accept that`,
      );
      expect(columnsToInferExact(cols)).toEqual(["email"]);
   });

   it("refuses a punctuation-insensitive column even when declared exact, with no fix, and never infers exact for it", async () => {
      const session = recorded({
         result: [described("code", "VARCHAR(10) COLLATE 'en-pi'")],
      });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         noShapes,
         deadline(),
      );
      const judged = judgeExtractColumns(cols, {
         connectionName: "sf",
         target: { queryName: "q" },
         exactCompare: ["code"],
      });
      expect(judged.findings).toEqual([
         {
            code: "extract-collation-unsupported",
            severity: "error",
            location: { queryName: "q", column: "code" },
            message:
               "q.code compares punctuation-insensitively on sf (en-pi), so 'a-b' = 'ab' may hold there; no compare= value declares that yet",
            why: 'an extract states how each column compares, and compare="exact" acknowledges only case, accent and padding: a punctuation-insensitive filter, grouping, join or access gate would answer differently, unacknowledged',
            fix: [],
         },
      ]);
      expect(judged.columns[0].duckdbType).toBeUndefined();
      expect(columnsToInferExact(cols)).toEqual([]);
      // A description that names a collation needs no canary.
      expect(session.statements).toHaveLength(2);
   });

   it("notes a locale's ordering, never refusing it", async () => {
      const session = recorded({
         result: [described("city", "VARCHAR(100) COLLATE 'de'")],
      });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         noShapes,
         deadline(),
      );
      const judged = judgeExtractColumns(cols, {
         connectionName: "sf",
         target: { queryName: "q" },
         exactCompare: [],
      });
      expect(judged.findings).toEqual([]);
      expect(judged.notices).toEqual([
         {
            code: "extract-collation-order",
            message:
               "q.city orders by the collation 'de' on sf; its stored copy compares exactly, in codepoint order",
            why: "equality is unchanged; order_by, min, max and range filters over it can differ",
            queryName: "q",
            path: "city",
         },
      ]);
   });

   describe("when the canary does not prove descriptions name a collation", () => {
      const projection = (column: string): ExtractColumnShape => ({
         name: column,
         projection: {
            kind: "table",
            tablePath: 'analytics.public."Customers"',
            column,
         },
      });

      it("reads a plain projection's collation from INFORMATION_SCHEMA, one read per table", async () => {
         const session = recorded({
            result: [
               described("name", "VARCHAR(16777216)"),
               described("email", "VARCHAR(16777216)"),
            ],
            canary: [described("c", "VARCHAR(1)")],
            catalog: () => [
               { column: "name", collation: null, table_type: "BASE TABLE" },
               {
                  column: "email",
                  collation: "en-ci",
                  table_type: "BASE TABLE",
               },
            ],
         });
         const cols = await describeSnowflakeColumns(
            session,
            SQL,
            new Map([
               ["name", projection("name")],
               ["email", projection("email")],
            ]),
            deadline(),
         );
         expect(
            cols.map((c) => (c.type.kind === "scalar" ? c.type.text : null)),
         ).toEqual([
            { kind: "bytewise" },
            {
               kind: "equality",
               reason:
                  "compares under the collation 'en-ci' (case-insensitive)",
               axes: ["case"],
            },
         ]);
         const reads = session.statements.filter((s) =>
            s.sql.includes("INFORMATION_SCHEMA"),
         );
         expect(reads).toHaveLength(1);
         expect(reads[0].sql).toContain(
            "FROM ANALYTICS.INFORMATION_SCHEMA.COLUMNS c JOIN ANALYTICS.INFORMATION_SCHEMA.TABLES t",
         );
         // A bare name as Snowflake stores it, a quoted one as written.
         expect(reads[0].binds).toEqual(["PUBLIC", "Customers"]);
      });

      it("leaves a view's column, and a computed column, unknown", async () => {
         const viewSession = recorded({
            result: [described("name", "VARCHAR(16777216)")],
            canary: new Error("Insufficient privileges"),
            catalog: () => [
               { column: "name", collation: null, table_type: "VIEW" },
            ],
         });
         const [viewCol] = await describeSnowflakeColumns(
            viewSession,
            SQL,
            new Map([["name", projection("name")]]),
            deadline(),
         );
         expect(viewCol.type).toMatchObject({
            text: {
               kind: "unknown",
               reason: `its table analytics.public."Customers" is a view, not a base table, whose columns' collations its catalog may not state`,
            },
         });
         const computed = recorded({
            result: [described("label", "VARCHAR(200)")],
         });
         const [label] = await describeSnowflakeColumns(
            computed,
            SQL,
            noShapes,
            deadline(),
         );
         expect(label.type).toMatchObject({
            text: {
               kind: "unknown",
               reason:
                  "this account's result descriptions are not proved to name a collation, and the column is not a plain projection of a table column",
            },
         });
         expect(columnsToInferExact([label])).toEqual(["label"]);
      });

      it("leaves a column unknown when its table is not named in full or its catalog read fails", async () => {
         const partial = recorded({
            result: [described("name", "VARCHAR(10)")],
         });
         const [a] = await describeSnowflakeColumns(
            partial,
            SQL,
            new Map([
               [
                  "name",
                  {
                     name: "name",
                     projection: {
                        kind: "table",
                        tablePath: "customers",
                        column: "name",
                     },
                  },
               ],
            ]),
            deadline(),
         );
         expect(a.type).toMatchObject({
            text: {
               kind: "unknown",
               reason: "its table customers is not named in full",
            },
         });
         const failing = recorded({
            result: [described("name", "VARCHAR(10)")],
            catalog: () => new Error("Object does not exist"),
         });
         const [b] = await describeSnowflakeColumns(
            failing,
            SQL,
            new Map([["name", projection("name")]]),
            deadline(),
         );
         expect(b.type).toMatchObject({
            text: {
               kind: "unknown",
               reason:
                  "its table's INFORMATION_SCHEMA could not be read: Object does not exist",
            },
         });
      });
   });

   it("runs the statement, reading no row, when a describe-only statement cannot be described", async () => {
      const session = recorded({
         result: [described("n", "NUMBER(38,0)")],
         describeOnly: "fails",
      });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         noShapes,
         deadline(),
      );
      expect(cols[0].type).toMatchObject({ duckdb: "HUGEINT" });
      expect(
         session.statements.map((s) => [s.sql, s.describeOnly ?? false]),
      ).toEqual([
         [
            `SELECT * FROM (\nSELECT base."name" as "name" FROM ANALYTICS.PUBLIC.CUSTOMERS as base\n) LIMIT 0`,
            true,
         ],
         ["DESCRIBE RESULT '01b2-1'", false],
         [
            `SELECT * FROM (\nSELECT base."name" as "name" FROM ANALYTICS.PUBLIC.CUSTOMERS as base\n) LIMIT 0`,
            false,
         ],
         ["DESCRIBE RESULT '01b2-3'", false],
      ]);
   });

   it("closes the query on its own line, so a trailing -- comment cannot swallow the wrapper", () => {
      expect(snowflakeDescribeSql("SELECT 1 AS a -- note;\n;")).toBe(
         "SELECT * FROM (\nSELECT 1 AS a -- note\n) LIMIT 0",
      );
   });

   it("issues nothing once the deadline has passed", async () => {
      const session = recorded({ result: [described("n", "DATE")] });
      const spent = new DescribeDeadline(1);
      await new Promise((r) => setTimeout(r, 5));
      await expect(
         describeSnowflakeColumns(session, SQL, noShapes, spent),
      ).rejects.toBeInstanceOf(DescribeTimeoutError);
      expect(session.statements).toEqual([]);
   });

   it("throws when the query cannot be described, and on running out of time", async () => {
      await expect(
         describeSnowflakeColumns(
            recorded({
               result: [],
               fail: new Error("SQL compilation error: invalid identifier"),
            }),
            SQL,
            noShapes,
            deadline(),
         ),
      ).rejects.toThrow("invalid identifier");
      const hanging: SnowflakeDescribeSession = {
         query: () => new Promise<never>(() => undefined),
      };
      await expect(
         describeSnowflakeColumns(
            hanging,
            SQL,
            noShapes,
            new DescribeDeadline(20),
         ),
      ).rejects.toBeInstanceOf(DescribeTimeoutError);
   });
});

describe("a plain projection is judged by its table's catalog, never by the canary (review H2)", () => {
   const projection: ExtractColumnShape = {
      name: "email",
      projection: {
         kind: "table",
         tablePath: "ANALYTICS.PUBLIC.CUSTOMERS",
         column: "EMAIL",
      },
   };
   const catalog = (collation: string | null) => () => [
      { column: "EMAIL", collation, table_type: "BASE TABLE" },
   ];

   it("reads INFORMATION_SCHEMA even when the canary would pass, and refuses its en-ci", async () => {
      const session = recorded({
         result: [described("email", "VARCHAR(320)")],
         canary: CANARY_PASSES,
         catalog: catalog("en-ci"),
      });
      const [email] = await describeSnowflakeColumns(
         session,
         SQL,
         new Map([["email", projection]]),
         deadline(),
      );
      expect(email.type).toMatchObject({
         text: { kind: "equality", axes: ["case"] },
      });
      // No canary is run for a projection.
      expect(
         session.statements.some(
            (s) => s.sql === SNOWFLAKE_COLLATION_CANARY_SQL,
         ),
      ).toBe(false);
   });

   it("takes the stricter of the description's collation and the catalog's", async () => {
      const named = recorded({
         result: [described("email", "VARCHAR(320) COLLATE 'en-ci'")],
         catalog: catalog(null),
      });
      const [a] = await describeSnowflakeColumns(
         named,
         SQL,
         new Map([["email", projection]]),
         deadline(),
      );
      expect(a.type).toMatchObject({ text: { kind: "equality" } });
      const ordered = recorded({
         result: [described("email", "VARCHAR(320) COLLATE 'de'")],
         catalog: catalog("en-pi"),
      });
      const [b] = await describeSnowflakeColumns(
         ordered,
         SQL,
         new Map([["email", projection]]),
         deadline(),
      );
      expect(b.type).toMatchObject({
         text: { kind: "unsupported", collation: "en-pi" },
      });
   });

   it("orders the verdicts: unsupported, equality (axes joined), unknown, order, byte-wise", () => {
      const ci = snowflakeCollationComparison("en-ci");
      const ai = snowflakeCollationComparison("en-ai");
      expect(stricterComparison(ci, ai)).toMatchObject({
         kind: "equality",
         axes: ["case", "accent"],
      });
      expect(
         stricterComparison(
            { kind: "unknown", reason: "r" },
            { kind: "order", collation: "c" },
         ).kind,
      ).toBe("unknown");
      expect(stricterComparison({ kind: "bytewise" }, ci)).toBe(ci);
      expect(
         stricterComparison(ci, snowflakeCollationComparison("en-pi")).kind,
      ).toBe("unsupported");
   });
});

describe("a locale that is also a specifier's name (review M1)", () => {
   it.each(["cs", "as", "ps"])(
      "reads %s first as the locale, which orders, never as byte-wise",
      (locale) => {
         expect(snowflakeCollationComparison(locale)).toEqual({
            kind: "order",
            collation: `the collation '${locale}'`,
         });
      },
   );

   it("still reads them as specifiers after a locale, and a Czech accent-insensitive collation as one", () => {
      expect(snowflakeCollationComparison("en-cs-as-ps")).toEqual({
         kind: "order",
         collation: "the collation 'en-cs-as-ps'",
      });
      expect(snowflakeCollationComparison("cs-ai")).toMatchObject({
         kind: "equality",
         axes: ["accent"],
      });
   });
});
