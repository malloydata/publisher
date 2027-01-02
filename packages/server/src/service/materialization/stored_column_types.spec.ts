// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { queryTimezoneOf } from "../model/ir/compiled_model";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { NUMERIC_AS_BIGINT } from "../core/malloy_text";
import {
   bigIntegerReadOf,
   bigIntegerReads,
   ducklakeStoresAsDouble,
   exactInRecord,
   holdsZonedTimestamp,
   isZonedTimestamp,
   castToDeclaredTypes,
   liveKeepsBigIntegers,
   nativeTypeLookup,
   declaredColumnsOf,
   persistSourceDeclaredColumns,
   isCastConversionError,
   isExactIntegerOverflow,
   keepsWarehouseType,
   serveTypePlan,
   storedColumnsOfOutput,
   storedColumnTypeMismatches,
   spelledNativeType,
   storedMalloyType,
   storedTypeServesAs,
} from "./stored_column_types";

describe("storedTypeServesAs", () => {
   const cases: [string, string, boolean | undefined][] = [
      ["VARCHAR", "string", true],
      ["UUID", "string", true],
      ["INTEGER", "string", false],
      ["DECIMAL(18,3)", "number", true],
      ["HUGEINT", "number", true],
      ["UBIGINT", "number", true],
      ["DOUBLE", "number", true],
      ["VARCHAR", "number", false],
      ["BOOLEAN", "boolean", true],
      ["INTEGER", "boolean", false],
      ["DATE", "date", true],
      ["TIMESTAMP", "date", false],
      ["TIMESTAMP WITH TIME ZONE", "date", false],
      ["TIMESTAMP", "timestamp", true],
      ["TIMESTAMP_NS", "timestamp", true],
      ["TIMESTAMP WITH TIME ZONE", "timestamp", true],
      ["DATE", "timestamp", false],
      ["TIMESTAMP WITH TIME ZONE", "timestamptz", true],
      ["TIMESTAMP", "timestamptz", true],
      ["DATE", "timestamptz", false],
      // Unmapped stored types serve as json, which is no checked type.
      ["INTEGER[]", "number", false],
      ["STRUCT(a INTEGER)", "string", false],
      // Not compared: today's behaviour is kept.
      ["VARCHAR", "json", undefined],
      ["INTEGER[]", "array", undefined],
      ["BLOB", "sql native", undefined],
   ];
   for (const [stored, declared, expected] of cases) {
      it(`${stored} as ${declared}: ${expected}`, () => {
         expect(storedTypeServesAs(stored, declared)).toBe(expected);
      });
   }
});

describe("storedColumnTypeMismatches", () => {
   it("reports a mismatch under the author's spelling, matching case-insensitively", () => {
      expect(
         storedColumnTypeMismatches(
            [
               { name: "ORDER_MONTH", type: "TIMESTAMP" },
               { name: "amount", type: "DECIMAL(18,2)" },
               { name: "hidden", type: "VARCHAR" },
            ],
            [
               { name: "order_month", type: "date" },
               { name: "amount", type: "number" },
            ],
         ),
      ).toEqual([
         {
            column: "order_month",
            storedType: "TIMESTAMP",
            declaredType: "date",
         },
      ]);
   });

   it("matches nothing on an ambiguous fold", () => {
      expect(
         storedColumnTypeMismatches(
            [{ name: "aB", type: "TIMESTAMP" }],
            [
               { name: "ab", type: "date" },
               { name: "AB", type: "date" },
            ],
         ),
      ).toEqual([]);
   });
});

describe("declaredColumnsOf", () => {
   it("keeps named, typed fields and skips the rest", () => {
      expect(
         declaredColumnsOf([
            { name: "a", type: "date" },
            { name: "j", type: "join" },
            { name: 3, type: "number" },
            null,
            { type: "string" },
         ]),
      ).toEqual([
         { name: "a", type: "date" },
         { name: "j", type: "join" },
      ]);
   });

   it("reads a persist source's atomic fields, and none when they cannot be read", () => {
      const atomic = (name: string, type: string) => ({
         name,
         type,
         isAtomicField: () => true,
      });
      expect(
         persistSourceDeclaredColumns({
            _explore: {
               intrinsicFields: [
                  atomic("d", "date"),
                  { name: "v", type: "turtle", isAtomicField: () => false },
               ],
            },
         }),
      ).toEqual([{ name: "d", type: "date" }]);
      expect(
         persistSourceDeclaredColumns({
            get _explore(): { intrinsicFields: unknown[] } {
               throw new Error("no explore");
            },
         }),
      ).toEqual([]);
   });
});

describe("castToDeclaredTypes", () => {
   let duckdb: DuckDBConnection;
   beforeAll(() => {
      duckdb = new DuckDBConnection("cast_spec", ":memory:");
   });
   afterAll(async () => {
      await duckdb.close();
   });

   it("leaves the SELECT alone when nothing is castable", () => {
      const sql = "SELECT 1 AS n";
      expect(
         castToDeclaredTypes(sql, [
            { name: "n", type: "number" },
            { name: "t", type: "timestamp" },
         ]),
      ).toBe(sql);
   });

   it("casts string, boolean and date columns in place, keeping order and the rest", async () => {
      const sql = castToDeclaredTypes(
         `SELECT TIMESTAMP '2026-02-01 00:00:00' AS "Month", 1 AS flag,
                 42 AS code, 1.5 AS amount, TIMESTAMP '2026-02-01 10:00:00' AS ts -- a trailing comment
          ;`,
         [
            { name: "Month", type: "date" },
            { name: "flag", type: "boolean" },
            { name: "code", type: "string" },
            { name: "amount", type: "number" },
            { name: "ts", type: "timestamp" },
         ],
      );
      const described = (await duckdb.runSQL(`DESCRIBE ${sql}`)).rows as {
         column_name: string;
         column_type: string;
      }[];
      expect(described.map((c) => [c.column_name, c.column_type])).toEqual([
         ["Month", "DATE"],
         ["flag", "BOOLEAN"],
         ["code", "VARCHAR"],
         ["amount", "DECIMAL(2,1)"],
         ["ts", "TIMESTAMP"],
      ]);
      const [row] = (await duckdb.runSQL(sql)).rows;
      expect(row).toMatchObject({ flag: true, code: "42" });
   });

   it("quotes a name that needs it", () => {
      expect(
         castToDeclaredTypes("SELECT 1", [{ name: 'a"b', type: "date" }]),
      ).toContain('CAST("a""b" AS DATE) AS "a""b"');
   });
});

describe("the serve-side cast plan", () => {
   const m = (column: string, storedType: string, declaredType: string) => ({
      column,
      storedType,
      declaredType,
   });

   it("casts an integer flag to boolean and a naive timestamp to date", () => {
      expect(
         serveTypePlan([
            m("f", "INTEGER", "boolean"),
            m("d", "TIMESTAMP", "date"),
         ]),
      ).toEqual({
         casts: [
            { column: "f", castTo: "BOOLEAN" },
            { column: "d", castTo: "DATE" },
         ],
         unservable: [],
      });
   });

   it("dates an instant only without a query time zone", () => {
      const tz = m("d", "TIMESTAMP WITH TIME ZONE", "date");
      expect(serveTypePlan([tz]).casts).toEqual([
         { column: "d", castTo: "DATE" },
      ]);
      expect(serveTypePlan([tz], { queryTimezone: "Asia/Tokyo" })).toEqual({
         casts: [],
         unservable: [tz],
      });
   });

   it("casts nothing that could fail a query or has no single right type", () => {
      const text = [
         m("n", "VARCHAR", "number"),
         m("b", "VARCHAR", "boolean"),
         m("s", "INTEGER", "string"),
      ];
      expect(serveTypePlan(text)).toEqual({ casts: [], unservable: text });
   });
});

describe("the build cast under a query time zone", () => {
   it("leaves a date uncast, and still casts a boolean", () => {
      const sql = castToDeclaredTypes(
         "SELECT 1",
         [
            { name: "d", type: "date" },
            { name: "b", type: "boolean" },
         ],
         { queryTimezone: "Asia/Tokyo" },
      );
      expect(sql).toContain('CAST("b" AS BOOLEAN)');
      expect(sql).not.toContain("AS DATE");
   });

   it("reads the zone from the query stage that sets it", () => {
      expect(
         queryTimezoneOf({
            type: "query_source",
            query: { pipeline: [{ queryTimezone: "Asia/Tokyo" }, {}] },
         }),
      ).toBe("Asia/Tokyo");
      expect(queryTimezoneOf({ type: "table" })).toBeUndefined();
   });
});

describe("keepsWarehouseType", () => {
   it.each([
      ["BLOB", "string", true],
      ["INTERVAL", "string", true],
      [" interval ", "string", true],
      ["VARCHAR", "string", false],
      ["UUID", "string", false],
      ["INTEGER", "string", false],
      ["TIME", "string", false],
      // Only a declared `string` is cast to text in the first place.
      ["BLOB", "sql native", false],
      ["INTERVAL", "number", false],
   ])("%s declared %s: %p", (stored, declared, kept) => {
      expect(keepsWarehouseType(stored, declared)).toBe(kept);
   });
});

describe("isCastConversionError", () => {
   it("recognizes DuckDB refusing a value, and nothing else", () => {
      expect(
         isCastConversionError(
            new Error(
               "Conversion Error: Could not convert string 'open' to BOOL",
            ),
         ),
      ).toBe(true);
      expect(isCastConversionError(new Error("Binder Error: x"))).toBe(false);
   });
});

describe("isExactIntegerOverflow", () => {
   it("recognizes only a value too wide for DECIMAL(38,0)", () => {
      expect(
         isExactIntegerOverflow(
            new Error(
               "Conversion Error: Could not cast value 150000000000000000000000000000000000001 to DECIMAL(38,0) when casting from source column s",
            ),
         ),
      ).toBe(true);
      expect(
         isExactIntegerOverflow(
            new Error(
               "Conversion Error: Could not convert string 'x' to INT32",
            ),
         ),
      ).toBe(false);
      expect(
         isExactIntegerOverflow(
            new Error(
               "Conversion Error: Could not cast value 1e40 to DECIMAL(18,3)",
            ),
         ),
      ).toBe(false);
   });
});

describe("bigIntegerReads (known limitation 12)", () => {
   const big = { name: "id", type: "number", numberType: "bigint" };
   const fields = [
      big,
      { name: "n", type: "number", numberType: "integer" },
      { name: "amt", type: "number", numberType: "float" },
      { name: "label", type: "string" },
   ];
   const schema = (idType: string) => [
      { name: "id", type: idType },
      { name: "n", type: "BIGINT" },
      { name: "amt", type: "DECIMAL(38,0)" },
      { name: "label", type: "VARCHAR" },
   ];

   it("knows the 128-bit integers DuckLake stores as a DOUBLE", () => {
      for (const t of ["HUGEINT", "INT128", "UHUGEINT", "hugeint"]) {
         expect(ducklakeStoresAsDouble(t)).toBe(true);
      }
      for (const t of ["BIGINT", "DECIMAL(38,0)", "UBIGINT", "DOUBLE"]) {
         expect(ducklakeStoresAsDouble(t)).toBe(false);
      }
   });

   it("never touches a field live reads through a number: count(), a 32-bit sum, a DECIMAL", () => {
      const reads = bigIntegerReads(schema("BIGINT"), fields, {
         dialect: "duckdb",
         nativeTypeOf: () => "BIGINT",
      });
      expect(reads.map((r) => r.column)).toEqual(["id"]);
   });

   it("matches a stored column to its field by a unique case fold", () => {
      expect(
         bigIntegerReads([{ name: "ID", type: "BIGINT" }], [big], {
            dialect: "duckdb",
            nativeTypeOf: () => "BIGINT",
         }),
      ).toEqual([{ column: "ID", castTo: "BIGINT" }]);
   });

   const database = (dialect: string, nativeType: string | undefined) =>
      bigIntegerReads(schema("DOUBLE"), fields, {
         dialect,
         nativeTypeOf: nativeTypeLookup(
            nativeType === undefined ? [] : [{ name: "id", type: nativeType }],
         ),
      });

   it("reads a database column through a cast to exactly the warehouse type its build captured", () => {
      for (const [dialect, nativeType] of [
         ["postgres", "bigint"],
         ["duckdb", "BIGINT"],
         ["duckdb", "HUGEINT"],
         // Past HUGEINT: never narrowed to it (review of #1714).
         ["duckdb", "UHUGEINT"],
         ["snowflake", "NUMBER(38,0)"],
         ["standardsql", "INT64"],
         // Past BIGINT: never narrowed to it.
         ["sqlserver", "decimal(38,0)"],
         ["mysql", "decimal(38,0)"],
      ] as const) {
         expect(database(dialect, nativeType)).toEqual([
            { column: "id", castTo: nativeType },
         ]);
      }
   });

   // Both were left out until #3575: Malloy reads each as a float, and a cast
   // to BIGINT fails past 2^63 (review of #1714). Neither read narrows: on
   // Postgres `numeric + bigint` is `numeric`, and HUGEINT holds every
   // DECIMAL(38,0).
   it("reads a sum of BIGINTs exactly from the type each warehouse stores it as", () => {
      expect(database("postgres", "numeric")).toEqual([
         { column: "id", castTo: NUMERIC_AS_BIGINT },
      ]);
      expect(database("duckdb", "DECIMAL(38,0)")).toEqual([
         { column: "id", castTo: "HUGEINT" },
      ]);
      expect(database("duckdb", "DECIMAL(38, 0)")).toEqual([
         { column: "id", castTo: "HUGEINT" },
      ]);
   });

   it("leaves a Postgres numeric out of an inlined join's record", () => {
      const inRecord = (dialect: string, nativeType: string) =>
         bigIntegerReadOf(
            big,
            { name: "id", type: "DOUBLE" },
            { dialect, nativeTypeOf: () => nativeType, inRecord: true },
         );
      expect(inRecord("postgres", "numeric")).toEqual({ column: "id" });
      expect(inRecord("duckdb", "DECIMAL(38,0)")).toEqual({
         column: "id",
         castTo: "HUGEINT",
      });
   });

   it("leaves a database column out when no cast is exact in live's representation", () => {
      // A type with a scale is not the one a build gives a sum of BIGINTs.
      expect(database("postgres", "numeric(38,2)")).toEqual([{ column: "id" }]);
      expect(database("duckdb", "DECIMAL(38,2)")).toEqual([{ column: "id" }]);
      expect(database("standardsql", "BIGNUMERIC")).toEqual([{ column: "id" }]);
      // MySQL's CAST takes no integer type by name (only SIGNED or
      // UNSIGNED, which Malloy does not read as a number): a cast to the
      // captured `bigint` is a syntax error, so the column answers live.
      expect(database("mysql", "bigint")).toEqual([{ column: "id" }]);
      expect(database("mysql", "bigint unsigned")).toEqual([{ column: "id" }]);
      // No type captured (a table built before the capture, a host manifest
      // without it): nothing is known to be exact.
      expect(database("postgres", undefined)).toEqual([{ column: "id" }]);
      expect(database("duckdb", undefined)).toEqual([{ column: "id" }]);
      expect(database("snowflake", undefined)).toEqual([{ column: "id" }]);
      expect(database("sqlserver", undefined)).toEqual([{ column: "id" }]);
   });

   it("reads an uncaptured database BigQuery column through INT64, its only integer type", () => {
      expect(database("standardsql", undefined)).toEqual([
         { column: "id", castTo: "INT64" },
      ]);
      // A captured type still decides, even on BigQuery.
      expect(database("standardsql", "BIGNUMERIC")).toEqual([{ column: "id" }]);
   });

   it("matches a captured type to its column by a unique case fold", () => {
      const lookup = nativeTypeLookup([
         { name: "ID", type: "NUMBER(38,0)" },
         { name: "x", type: "a" },
         { name: "X", type: "b" },
      ]);
      expect(lookup("id")).toBe("NUMBER(38,0)");
      expect(lookup("x")).toBe("a");
      expect(lookup("missing")).toBeUndefined();
   });

   it("reads DuckDB as keeping every digit, though Malloy's flag says otherwise", () => {
      expect(liveKeepsBigIntegers("duckdb")).toBe(true);
      expect(liveKeepsBigIntegers("snowflake")).toBe(true);
      expect(liveKeepsBigIntegers(undefined)).toBe(true);
   });
});

describe("storedColumnsOfOutput: a bigint read back from a table", () => {
   it("is a BIGINT when asked (a schema read off a table), and a DOUBLE as before otherwise", () => {
      // Malloy reads a 64-bit integer column back as numberType `bigint`
      // (a captured database schema, the v1 cutover); a compiled output's
      // integer says `integer`. A #(materialize) plan's compiled output keeps
      // its mapping (`bigint` as DOUBLE).
      const fields = [
         { name: "a", type: "number", numberType: "bigint" },
         { name: "b", type: "number", numberType: "integer" },
         { name: "c", type: "number", numberType: "float" },
      ];
      expect(storedColumnsOfOutput(fields, { nested: true })).toEqual([
         { name: "a", type: "DOUBLE" },
         { name: "b", type: "BIGINT" },
         { name: "c", type: "DOUBLE" },
      ]);
      expect(
         storedColumnsOfOutput(fields, { nested: true, bigint: true }),
      ).toEqual([
         { name: "a", type: "BIGINT" },
         { name: "b", type: "BIGINT" },
         { name: "c", type: "DOUBLE" },
      ]);
   });
});

describe("storedColumnsOfOutput: a zoned timestamp in a list or struct", () => {
   const fields = [
      {
         name: "seen",
         type: "array",
         elementTypeDef: { type: "timestamptz" },
      },
      {
         name: "visit",
         type: "record",
         fields: [
            { name: "t", type: "timestamptz" },
            { name: "s", type: "string" },
         ],
      },
   ];

   it("leaves it out of a plan's compiled output, whose warehouse may not hold the zone", () => {
      expect(storedColumnsOfOutput(fields, { nested: true })).toEqual([]);
   });

   it("spells it from a table's own schema, so a build's capture holds it", () => {
      const captured = storedColumnsOfOutput(fields, {
         nested: true,
         timestamptz: true,
      });
      expect(captured).toEqual([
         { name: "seen", type: "TIMESTAMP WITH TIME ZONE[]" },
         {
            name: "visit",
            type: 'STRUCT("t" TIMESTAMP WITH TIME ZONE, "s" VARCHAR)',
         },
      ]);
      expect(captured.every((c) => holdsZonedTimestamp(c.type))).toBe(true);
   });
});

describe("holdsZonedTimestamp", () => {
   it.each([
      ["TIMESTAMP WITH TIME ZONE", true],
      ["timestamptz", true],
      ["TIMESTAMP WITH TIME ZONE[]", true],
      ["TIMESTAMPTZ[][]", true],
      ['STRUCT("t" TIMESTAMP WITH TIME ZONE, "s" VARCHAR)', true],
      ["STRUCT(a STRUCT(b TIMESTAMPTZ[]))[]", true],
      ["TIMESTAMP", false],
      ["TIMESTAMP[]", false],
      ['STRUCT("t" TIMESTAMP, "s" VARCHAR)', false],
      ["BIGINT[]", false],
      ["MAP(VARCHAR, TIMESTAMPTZ)", false],
      ["STRUCT(", false],
   ] as const)("%s holds one: %p", (type, holds) => {
      expect(holdsZonedTimestamp(type)).toBe(holds);
   });
});

describe("spelledNativeType of a catalog's nested type", () => {
   it("spells BigQuery's ARRAY and STRUCT as a capture spells the same columns", () => {
      const cases: [string, string][] = [
         ["ARRAY<STRING>", "VARCHAR[]"],
         ["ARRAY<INT64>", "BIGINT[]"],
         [
            "STRUCT<first_trip TIMESTAMP, last_trip TIMESTAMP>",
            'STRUCT("first_trip" TIMESTAMP, "last_trip" TIMESTAMP)',
         ],
         [
            "ARRAY<STRUCT<a STRING, `b c` NUMERIC(10, 2), d DATE>>",
            'STRUCT("a" VARCHAR, "b c" DOUBLE, "d" DATE)[]',
         ],
         [
            "STRUCT<s STRUCT<x BOOL>, l ARRAY<FLOAT64>>",
            'STRUCT("s" STRUCT("x" BOOLEAN), "l" DOUBLE[])',
         ],
      ];
      for (const [native, spelled] of cases) {
         expect(spelledNativeType(native, "standardsql")).toBe(spelled);
      }
      // Read back as the Malloy type live declares.
      expect(storedMalloyType("VARCHAR[]")).toBe("string[]");
   });

   it("spells none for a part with no spelling, or a type that does not parse", () => {
      for (const native of [
         "ARRAY<GEOGRAPHY>",
         "STRUCT<a STRING, b BYTES>",
         "STRUCT<a DATETIME>",
         "ARRAY<JSON>",
         "STRUCT<>",
         "STRUCT<a>",
         "ARRAY<STRING",
         "STRUCT<a STRING>>",
      ]) {
         expect(spelledNativeType(native, "standardsql")).toBeUndefined();
      }
   });

   it("spells none where a table holds no nests natively", () => {
      expect(spelledNativeType("ARRAY<STRING>", "postgres")).toBeUndefined();
      expect(spelledNativeType("text[]", "postgres")).toBeUndefined();
      expect(spelledNativeType("ARRAY", "snowflake")).toBeUndefined();
      expect(spelledNativeType("OBJECT", "snowflake")).toBeUndefined();
      // DuckDB's catalog names its own spelling, which a capture reads
      // through Malloy's schema reader instead.
      expect(spelledNativeType("VARCHAR[]", "duckdb")).toBeUndefined();
   });
});

describe("isZonedTimestamp", () => {
   it("reads a zoned timestamp spelled either way, case and padding aside", () => {
      for (const type of [
         "TIMESTAMP WITH TIME ZONE",
         "timestamptz",
         " TimestampTZ ",
         "timestamp with time zone",
      ]) {
         expect(isZonedTimestamp(type)).toBe(true);
      }
   });

   it("reads no other type, and no nested one, as zoned", () => {
      for (const type of [
         "TIMESTAMP",
         "TIMESTAMP_NS",
         "TIMESTAMP WITHOUT TIME ZONE",
         "TIMESTAMP  WITH TIME ZONE",
         "STRUCT(t TIMESTAMPTZ)",
         "TIMESTAMPTZ[]",
         "VARCHAR",
      ]) {
         expect(isZonedTimestamp(type)).toBe(false);
      }
   });
});

describe("exactInRecord", () => {
   const exact: Record<string, string[]> = {
      postgres: [
         ...["integer", "smallint", "double precision"],
         ...["numeric(15,0)", "NUMERIC(9, 0)", "text", "boolean", "date"],
         ...["character varying(20)", "integer[]", "text[]"],
         ...["timestamp without time zone", "timestamp with time zone"],
      ],
      snowflake: [...["NUMBER(15,0)", "NUMBER(9)", "FLOAT", "DOUBLE", "TEXT"]],
      mysql: ["int", "smallint", "double", "decimal(15,0)", "varchar(20)"],
      trino: ["integer", "bigint", "double", "varchar"],
      standardsql: ["INT64", "NUMERIC", "BIGNUMERIC", "FLOAT64"],
      duckdb: ["BIGINT", "HUGEINT", "DECIMAL(38,4)", "REAL"],
      databricks: ["bigint", "decimal(38,4)", "float"],
   };
   const inexact: Record<string, string[]> = {
      postgres: [
         ...["bigint", "numeric", "numeric(16,0)", "numeric(30,0)"],
         ...["numeric(20,4)", "numeric(9,2)", "real", "bigint[]"],
         // A domain, and what else Malloy does not know.
         ...["app.tenant", "uuid", "jsonb", ""],
      ],
      snowflake: ["NUMBER(38,0)", "NUMBER(16,0)", "NUMBER(9,2)", "NUMBER"],
      mysql: [
         "bigint",
         "decimal(16,0)",
         "decimal(9,2)",
         "numeric(20,0)",
         "float",
      ],
      trino: ["decimal(20,4)"],
      unknown_dialect: ["integer"],
   };
   for (const [types, expected] of [
      [exact, true],
      [inexact, false],
   ] as const) {
      for (const [dialect, names] of Object.entries(types)) {
         for (const type of names) {
            it(`${type} on ${dialect}: ${expected}`, () => {
               expect(exactInRecord(type, dialect)).toBe(expected);
            });
         }
      }
   }
});
