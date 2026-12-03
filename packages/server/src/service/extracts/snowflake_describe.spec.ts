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
 * A session answering from recordings: each statement it runs is kept,
 * `DESCRIBE RESULT LAST_QUERY_ID()` answers the description of the
 * statement before it, and an INFORMATION_SCHEMA read answers `catalog`.
 */
function recorded(opts: {
   result: Record<string, unknown>[];
   canary?: Record<string, unknown>[] | Error;
   catalog?: (
      sql: string,
      binds: readonly string[],
   ) => Record<string, unknown>[] | Error;
   fail?: Error;
}): SnowflakeDescribeSession & {
   statements: { sql: string; binds?: readonly string[] }[];
} {
   const statements: { sql: string; binds?: readonly string[] }[] = [];
   let last: "query" | "canary" | undefined;
   return {
      statements,
      async query(sql, binds) {
         statements.push({ sql, ...(binds ? { binds } : {}) });
         if (sql === SNOWFLAKE_COLLATION_CANARY_SQL) {
            if (opts.canary instanceof Error) throw opts.canary;
            last = "canary";
            return [];
         }
         if (sql === "DESCRIBE RESULT LAST_QUERY_ID()") {
            if (last === "canary") {
               return (
                  (opts.canary as Record<string, unknown>[] | undefined) ?? [
                     described("c", "VARCHAR(1)"),
                  ]
               );
            }
            return opts.result;
         }
         if (/INFORMATION_SCHEMA/.test(sql)) {
            const r = opts.catalog?.(sql, binds ?? []) ?? [];
            if (r instanceof Error) throw r;
            return r;
         }
         if (opts.fail) throw opts.fail;
         last = "query";
         return [];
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
         reason: "ignores punctuation under the collation 'en-pi'",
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
      ["NUMBER(38,0)", "DECIMAL(38,0)"],
      ["NUMBER(18,0)", "DECIMAL(18,0)"],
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

   it("describes on one session, LIMIT 0 then DESCRIBE RESULT, and maps every type", async () => {
      const session = recorded({ result: RESULT, canary: CANARY_PASSES });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         noShapes,
         deadline(),
      );
      expect(session.statements.map((s) => s.sql)).toEqual([
         `SELECT * FROM (SELECT base."name" as "name" FROM ANALYTICS.PUBLIC.CUSTOMERS as base) LIMIT 0`,
         "DESCRIBE RESULT LAST_QUERY_ID()",
         SNOWFLAKE_COLLATION_CANARY_SQL,
         "DESCRIBE RESULT LAST_QUERY_ID()",
      ]);
      const judged = judgeExtractColumns(cols, {
         connectionName: "sf",
         target: { queryName: "q" },
         exactCompare: ["email"],
      });
      expect(
         Object.fromEntries(judged.columns.map((c) => [c.name, c.duckdbType])),
      ).toEqual({
         id: "DECIMAL(38,0)",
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
            code: "extract-collation-unacknowledged",
            severity: "error",
            location: { queryName: "q", column: "code" },
            message:
               "q.code ignores punctuation under the collation 'en-pi' on sf: no compare= value acknowledges that, so give the column another collation at the origin, or leave it out of the query",
            why: "a filter, a grouping, a join or an access gate over this column can answer differently once extracted, in a way an extract cannot declare",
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
         query: () => new Promise(() => undefined),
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
