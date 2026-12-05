// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Snowflake describe over recorded describe-only row types and
 * `INFORMATION_SCHEMA` outputs, with no warehouse: the type mapping, the
 * collation judgement, and which statements a describe sends.
 *
 * A recorded row type is in the shape snowflake-sdk reports a describe-only
 * statement's columns (`Column.getType()`, `getPrecision()`, `getScale()`:
 * `fixed` with precision and scale, `timestamp_ntz` with its fractional
 * digits as scale, `text`, `geography`, …).
 * `describe_extract_snowflake.spec.ts` runs the same against a live
 * account when one is configured.
 */

import { describe, expect, it } from "bun:test";
import type { ExtractDescribeColumn } from "../governance/ir/extract_query_shape";
import { DescribeDeadline, DescribeTimeoutError } from "./describe_timeout";
import { judgeExtractColumns } from "./extract_types";
import {
   catalogColumnName,
   describeSnowflakeColumns,
   parseSnowflakeType,
   SNOWFLAKE_COMPUTED_TEXT_UNKNOWN,
   type SnowflakeDescribeSession,
   type SnowflakeResultColumn,
   snowflakeCollationComparison,
   snowflakeDescribeSql,
   snowflakeOriginType,
   snowflakeRowTypeText,
} from "./snowflake_describe";

/** A row-type column, as snowflake-sdk reports one. */
function col(
   name: string,
   type: string,
   precision: number | null = null,
   scale: number | null = null,
): SnowflakeResultColumn {
   return { name, type, precision, scale };
}

/** An `INFORMATION_SCHEMA` read of one base table: each column's collation. */
function baseTable(
   collations: Record<string, string | null>,
   tableType = "BASE TABLE",
) {
   return () =>
      Object.entries(collations).map(([column, collation]) => ({
         column,
         collation,
         table_type: tableType,
      }));
}

/**
 * A session answering from recordings: each statement it sends is kept with
 * its options; a describe-only statement answers `rowType` (or fails with
 * `fail`); an INFORMATION_SCHEMA read answers `catalog`.
 */
function recorded(opts: {
   rowType: SnowflakeResultColumn[];
   catalog?: (
      sql: string,
      binds: readonly string[],
   ) => Record<string, unknown>[] | Error;
   fail?: Error;
   /**
    * The table's effective `DEFAULT_DDL_COLLATION`, as `SHOW PARAMETERS`
    * answers it: a value (empty: none), null for no row, or an error.
    */
   ddlDefault?: string | null | Error;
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
         if (/INFORMATION_SCHEMA/.test(sql)) {
            const r = opts.catalog?.(sql, binds ?? []) ?? [];
            if (r instanceof Error) throw r;
            return { rows: r, queryId };
         }
         if (/^SHOW PARAMETERS/.test(sql)) {
            const v = opts.ddlDefault === undefined ? "" : opts.ddlDefault;
            if (v instanceof Error) throw v;
            return {
               rows:
                  v === null
                     ? []
                     : [
                          {
                             key: "DEFAULT_DDL_COLLATION",
                             value: v,
                             default: "",
                             level: v === "" ? "" : "SCHEMA",
                          },
                       ],
               queryId,
            };
         }
         if (opts.fail) throw opts.fail;
         return {
            rows: [],
            queryId,
            ...(describeOnly ? { columns: opts.rowType } : {}),
         };
      },
   };
}

const SQL = `SELECT base."name" as "name" FROM ANALYTICS.PUBLIC.CUSTOMERS as base;`;
const CALLER = `SELECT base."name" as "name" FROM ANALYTICS.PUBLIC.CUSTOMERS as base`;
const deadline = () => new DescribeDeadline(5_000);
const noShapes = new Map<string, ExtractDescribeColumn>();

/** A plain projection of `column` of `ANALYTICS.PUBLIC.CUSTOMERS`. */
function projection(name: string, column = name.toUpperCase()) {
   return [
      name,
      {
         name,
         projection: {
            kind: "table",
            tablePath: "ANALYTICS.PUBLIC.CUSTOMERS",
            column,
         },
      } as ExtractDescribeColumn,
   ] as const;
}

/** No statement but a describe-only one carries the caller's text. */
function callerTextOnlyDescribed(
   statements: { sql: string; describeOnly?: boolean }[],
) {
   for (const s of statements) {
      if (s.sql.includes(CALLER)) expect(s.describeOnly).toBe(true);
   }
}

describe("parseSnowflakeType", () => {
   it("splits a type into its name and arguments", () => {
      expect(parseSnowflakeType("NUMBER(38,0)")).toEqual({
         base: "NUMBER",
         args: ["38", "0"],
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

   it("does not parse anything after a type, or an unclosed argument list", () => {
      expect(parseSnowflakeType("VARCHAR(10) COLLATE 'en-ci'")).toBeUndefined();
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
      const reasons: [string, string][] = [
         ["en-ci", "case-insensitive"],
         ["upper", "case-insensitive"],
         ["utf8-lower", "case-insensitive"],
         ["fr-ci-ai", "case-insensitive, accent-insensitive"],
         ["en-rtrim", "ignoring trailing spaces"],
         ["ltrim", "ignoring leading spaces"],
         [
            "en-ci-trim",
            "case-insensitive, ignoring leading spaces, ignoring trailing spaces",
         ],
      ];
      for (const [spec, words] of reasons) {
         expect(snowflakeCollationComparison(spec)).toEqual({
            kind: "equality",
            reason: `compares under the collation '${spec}' (${words})`,
         });
      }
   });

   it("refuses punctuation-insensitivity, which no compare= value acknowledges", () => {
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
      ["NUMBER(38,0)", "DECIMAL(38,0)"],
      ["NUMBER(19,0)", "DECIMAL(19,0)"],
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

   it("gives text the comparison its caller reads", () => {
      expect(
         snowflakeOriginType("VARCHAR", () =>
            snowflakeCollationComparison("en-ci"),
         ),
      ).toEqual({
         kind: "scalar",
         origin: "VARCHAR",
         duckdb: "VARCHAR",
         text: {
            kind: "equality",
            reason: "compares under the collation 'en-ci' (case-insensitive)",
         },
      });
   });

   it("refuses a NUMBER whose precision and scale are not both reported, rather than assume a scale of 0", () => {
      for (const origin of ["NUMBER", "NUMBER(38)"]) {
         expect(snowflakeOriginType(origin, bytewise)).toEqual({
            kind: "unmapped",
            origin: `${origin}, its precision and scale not reported`,
         });
      }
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

describe("snowflakeRowTypeText", () => {
   it.each([
      [col("a", "fixed", 38, 0), "NUMBER(38,0)"],
      [col("a", "fixed", 12, 2), "NUMBER(12,2)"],
      [col("a", "fixed"), "NUMBER"],
      [col("a", "fixed", 38), "NUMBER"],
      [col("a", "fixed", null, 0), "NUMBER"],
      [col("a", "real", 38, 0), "FLOAT"],
      [col("a", "text", 16777216), "VARCHAR"],
      [col("a", "binary", 8388608), "BINARY"],
      [col("a", "boolean"), "BOOLEAN"],
      [col("a", "date"), "DATE"],
      [col("a", "time", 0, 9), "TIME(9)"],
      [col("a", "timestamp_ntz", 0, 9), "TIMESTAMP_NTZ(9)"],
      [col("a", "timestamp_ltz", 0, 3), "TIMESTAMP_LTZ(3)"],
      [col("a", "timestamp_tz"), "TIMESTAMP_TZ(9)"],
      [col("a", "variant"), "VARIANT"],
      [col("a", "object"), "OBJECT"],
      [col("a", "array"), "ARRAY"],
      [col("a", "map"), "MAP"],
      [col("a", "geography"), "GEOGRAPHY"],
      [col("a", "decfloat"), "DECFLOAT"],
      [col("a", "vector"), "VECTOR"],
   ])("writes %o as %s", (c, text) => {
      expect(snowflakeRowTypeText(c)).toBe(text);
   });
});

describe("describeSnowflakeColumns", () => {
   const ROW_TYPE = [
      col("id", "fixed", 38, 0),
      col("small", "fixed", 18, 0),
      col("amount", "fixed", 12, 2),
      col("score", "real", 38, 0),
      col("active", "boolean"),
      col("signup", "date"),
      col("created_at", "timestamp_ntz", 0, 9),
      col("seen_at", "timestamp_ltz", 0, 9),
      col("paid_at", "timestamp_tz", 0, 9),
      col("name", "text", 16777216),
      col("email", "text", 320),
      col("label", "text", 200),
      col("payload", "variant"),
      col("area", "geography"),
   ];
   const SHAPES = new Map([projection("name"), projection("email")]);
   const CATALOG = baseTable({ NAME: null, EMAIL: "en-ci" });

   it("sends the caller's text once, describe-only and one statement, then reads only Publisher's own catalog statement", async () => {
      const session = recorded({ rowType: ROW_TYPE, catalog: CATALOG });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         SHAPES,
         deadline(),
      );
      expect(session.statements[0]).toMatchObject({
         sql: `SELECT * FROM (\n${CALLER}\n) AS extract_describe LIMIT 0`,
         describeOnly: true,
      });
      // One catalog read for the table both projections read, and one read
      // of its DDL default, for NAME, whose catalog names no collation.
      expect(session.statements).toHaveLength(3);
      expect(session.statements[1].sql).toContain(
         'FROM "ANALYTICS".INFORMATION_SCHEMA.COLUMNS c JOIN "ANALYTICS".INFORMATION_SCHEMA.TABLES t',
      );
      expect(session.statements[1].binds).toEqual(["PUBLIC", "CUSTOMERS"]);
      expect(session.statements[2].sql).toBe(
         `SHOW PARAMETERS LIKE 'DEFAULT_DDL_COLLATION' IN TABLE "ANALYTICS"."PUBLIC"."CUSTOMERS"`,
      );
      callerTextOnlyDescribed(session.statements);
      for (const s of session.statements) {
         expect(s.timeoutMs).toBeGreaterThan(0);
         expect(s.timeoutMs).toBeLessThanOrEqual(5_000);
      }
      const judged = judgeExtractColumns(cols, {
         connectionName: "sf",
         target: { queryName: "q" },
         exactCompare: ["email", "label"],
      });
      expect(
         Object.fromEntries(judged.columns.map((c) => [c.name, c.duckdbType])),
      ).toEqual({
         id: "DECIMAL(38,0)",
         small: "BIGINT",
         amount: "DECIMAL(12,2)",
         score: "DOUBLE",
         active: "BOOLEAN",
         signup: "DATE",
         created_at: "TIMESTAMP",
         seen_at: "TIMESTAMP",
         paid_at: "TIMESTAMP WITH TIME ZONE",
         name: "VARCHAR",
         email: "VARCHAR",
         label: "VARCHAR",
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

   it('judges a projection by its catalog collation and a computed column unknown, refusing each until declared compare="exact"', async () => {
      const session = recorded({ rowType: ROW_TYPE, catalog: CATALOG });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         SHAPES,
         deadline(),
      );
      const byName = new Map(cols.map((c) => [c.name, c.type]));
      expect(byName.get("name")).toMatchObject({ text: { kind: "bytewise" } });
      expect(byName.get("label")).toMatchObject({
         text: { kind: "unknown", reason: SNOWFLAKE_COMPUTED_TEXT_UNKNOWN },
      });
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
      const label = judged.findings.find((f) => f.location.column === "label");
      expect(label?.message).toBe(
         `could not determine how q.label compares on sf (${SNOWFLAKE_COMPUTED_TEXT_UNKNOWN}); declare #(column) compare="exact" on label if it may compare exactly`,
      );
   });

   it("refuses a punctuation-insensitive column even when declared exact and with no fix", async () => {
      const session = recorded({
         rowType: [col("code", "text", 10)],
         catalog: baseTable({ CODE: "en-pi" }),
      });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         new Map([projection("code")]),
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
   });

   it("notes a locale's ordering, never refusing it", async () => {
      const session = recorded({
         rowType: [col("city", "text", 100)],
         catalog: baseTable({ CITY: "de" }),
      });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         new Map([projection("city")]),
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

   it("reads a quoted table name as written, one catalog read per table", async () => {
      const session = recorded({
         rowType: [col("name", "text", 10), col("email", "text", 10)],
         catalog: baseTable({ name: null, email: "en-ci" }),
      });
      const quoted = (n: string) =>
         [
            n,
            {
               name: n,
               projection: {
                  kind: "table",
                  tablePath: 'analytics.public."Customers"',
                  column: n,
               },
            } as ExtractDescribeColumn,
         ] as const;
      await describeSnowflakeColumns(
         session,
         SQL,
         new Map([quoted("name"), quoted("email")]),
         deadline(),
      );
      const reads = session.statements.filter((s) =>
         s.sql.includes("INFORMATION_SCHEMA"),
      );
      expect(reads).toHaveLength(1);
      // A bare name as Snowflake stores it, a quoted one as written.
      expect(reads[0].binds).toEqual(["PUBLIC", "Customers"]);
   });

   it("finds a lower-case or quoted projection column under the name the catalog stores", async () => {
      const session = recorded({
         rowType: [
            col("email", "text", 10),
            col("nick", "text", 10),
            col("Tag", "text", 10),
         ],
         // EMAIL was created bare; "nick" and "Tag" were created quoted.
         catalog: baseTable({ EMAIL: "en-ci", nick: "de", Tag: null }),
      });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         new Map([
            projection("email", "email"),
            projection("nick", '"nick"'),
            projection("Tag", '"Tag"'),
         ]),
         deadline(),
      );
      const text = (name: string) => {
         const t = cols.find((c) => c.name === name)?.type;
         return t?.kind === "scalar" ? t.text : undefined;
      };
      expect(text("email")).toEqual(snowflakeCollationComparison("en-ci"));
      expect(text("nick")).toEqual(snowflakeCollationComparison("de"));
      // No catalog collation: the table's DEFAULT_DDL_COLLATION decides.
      expect(text("Tag")).toEqual({ kind: "bytewise" });
   });

   it("reads a projection column by Snowflake's identifier rules", () => {
      const names = ["ID", "id", "Mixed", "ONLY_UPPER", "Ab", "aB"];
      // As written first: a stored lower-case name is never folded away.
      expect(catalogColumnName(names, "id")).toBe("id");
      expect(catalogColumnName(names, "ID")).toBe("ID");
      expect(catalogColumnName(names, '"Mixed"')).toBe("Mixed");
      // A bare name is stored upper-cased.
      expect(catalogColumnName(names, "only_upper")).toBe("ONLY_UPPER");
      // Else the one name equal ignoring case.
      expect(catalogColumnName(names, "mixed")).toBe("Mixed");
      // A quoted name is exact: another case is another column.
      expect(catalogColumnName(names, '"only_upper"')).toBeUndefined();
      // Several equal ignoring case, none upper-cased: none, as for no match.
      expect(catalogColumnName(names, "ab")).toBeUndefined();
      expect(catalogColumnName(names, "missing")).toBeUndefined();
   });

   it("leaves a view's column, a table not named in full, and a failed catalog read unknown", async () => {
      const cases: [
         ExtractDescribeColumn,
         ReturnType<typeof baseTable> | (() => Error),
         string,
      ][] = [
         [
            projection("name")[1],
            baseTable({ NAME: null }, "VIEW"),
            "its table ANALYTICS.PUBLIC.CUSTOMERS is a view, not a base table, whose columns' collations its catalog may not state",
         ],
         [
            {
               name: "name",
               projection: {
                  kind: "table",
                  tablePath: "customers",
                  column: "NAME",
               },
            },
            baseTable({ NAME: null }),
            "its table customers is not named in full",
         ],
         [
            projection("name")[1],
            () => new Error("Object does not exist"),
            "its table's INFORMATION_SCHEMA could not be read: Object does not exist",
         ],
      ];
      for (const [shape, catalog, reason] of cases) {
         const [c] = await describeSnowflakeColumns(
            recorded({ rowType: [col("name", "text", 10)], catalog }),
            SQL,
            new Map([["name", shape]]),
            deadline(),
         );
         expect(c.type).toMatchObject({ text: { kind: "unknown", reason } });
      }
   });

   it("closes the query on its own line, so a trailing -- comment cannot swallow the wrapper", () => {
      expect(snowflakeDescribeSql("SELECT 1 AS a -- note;\n;")).toBe(
         "SELECT * FROM (\nSELECT 1 AS a -- note\n) AS extract_describe LIMIT 0",
      );
   });

   it("refuses a query the describe-only statement cannot describe, and never runs it instead", async () => {
      // The describe-only statement fails: no other statement follows.
      const failing = recorded({
         rowType: [],
         fail: new Error("SQL compilation error: invalid identifier"),
      });
      await expect(
         describeSnowflakeColumns(failing, SQL, noShapes, deadline()),
      ).rejects.toThrow("invalid identifier");
      expect(failing.statements).toHaveLength(1);
      expect(failing.statements[0].describeOnly).toBe(true);
      // It answers no row type: refused, with nothing run.
      const empty = recorded({ rowType: [] });
      await expect(
         describeSnowflakeColumns(empty, SQL, noShapes, deadline()),
      ).rejects.toThrow("the describe-only statement returned no columns");
      expect(empty.statements).toHaveLength(1);
      callerTextOnlyDescribed([...failing.statements, ...empty.statements]);
   });

   it("issues nothing once the deadline has passed, and times out a statement that never answers", async () => {
      const session = recorded({ rowType: [col("n", "date")] });
      const spent = new DescribeDeadline(1);
      await new Promise((r) => setTimeout(r, 5));
      await expect(
         describeSnowflakeColumns(session, SQL, noShapes, spent),
      ).rejects.toBeInstanceOf(DescribeTimeoutError);
      expect(session.statements).toEqual([]);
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

describe("a locale that is also a specifier's name", () => {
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
      expect(snowflakeCollationComparison("cs-ai")).toEqual({
         kind: "equality",
         reason: "compares under the collation 'cs-ai' (accent-insensitive)",
      });
   });
});

describe("a column whose catalog names no collation is judged by its table's DEFAULT_DDL_COLLATION", () => {
   async function judged(ddlDefault: string | null | Error) {
      const session = recorded({
         rowType: [col("name", "text", 10), col("city", "text", 10)],
         catalog: baseTable({ NAME: null, CITY: null }),
         ddlDefault,
      });
      const cols = await describeSnowflakeColumns(
         session,
         SQL,
         new Map([projection("name"), projection("city")]),
         deadline(),
      );
      const shows = session.statements.filter((s) =>
         s.sql.startsWith("SHOW PARAMETERS"),
      );
      // Read once per table, whatever its columns.
      expect(shows).toHaveLength(1);
      return cols.map((c) => (c.type.kind === "scalar" ? c.type.text : null));
   }

   it("is byte-wise when the default is empty", async () => {
      expect(await judged("")).toEqual([
         { kind: "bytewise" },
         { kind: "bytewise" },
      ]);
   });

   it("takes the default's collation when one is set: en-ci changes equality", async () => {
      const [name] = await judged("en-ci");
      expect(name).toEqual({
         kind: "equality",
         reason: "compares under the collation 'en-ci' (case-insensitive)",
      });
   });

   it("is unknown when the default cannot be read, or is not reported", async () => {
      const [failed] = await judged(new Error("Insufficient privileges"));
      expect(failed).toEqual({
         kind: "unknown",
         reason:
            "its catalog names no collation, and its table's DEFAULT_DDL_COLLATION could not be read: Insufficient privileges",
      });
      const [absent] = await judged(null);
      expect(absent).toEqual({
         kind: "unknown",
         reason:
            "its catalog names no collation, and its table's DEFAULT_DDL_COLLATION was not reported",
      });
   });

   it("quotes every part of the table it names", async () => {
      const session = recorded({
         rowType: [col("name", "text", 10)],
         catalog: baseTable({ name: null }),
      });
      await describeSnowflakeColumns(
         session,
         SQL,
         new Map([
            [
               "name",
               {
                  name: "name",
                  projection: {
                     kind: "table",
                     tablePath: 'analytics.public."My ""T"""',
                     column: "name",
                  },
               } as ExtractDescribeColumn,
            ],
         ]),
         deadline(),
      );
      expect(session.statements.at(-1)?.sql).toBe(
         `SHOW PARAMETERS LIKE 'DEFAULT_DDL_COLLATION' IN TABLE "ANALYTICS"."PUBLIC"."My ""T"""`,
      );
   });

   it("is not read when the catalog names the column's collation", async () => {
      const session = recorded({
         rowType: [col("email", "text", 10)],
         catalog: baseTable({ EMAIL: "en-ci" }),
      });
      await describeSnowflakeColumns(
         session,
         SQL,
         new Map([projection("email")]),
         deadline(),
      );
      expect(
         session.statements.some((s) => s.sql.startsWith("SHOW PARAMETERS")),
      ).toBe(false);
   });
});
