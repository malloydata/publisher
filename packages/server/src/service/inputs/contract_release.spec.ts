// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A contract captured by another release (docs/inputs.md): the release is
// recorded, an old contract without it still reads, and a difference only a
// release's reading makes is reported, never refused, while a real change
// still refuses.
import { describe, expect, it } from "bun:test";
import { checkInferred, spellsMembers } from "./binding_check";
import {
   buildContract,
   decodeContract,
   type ContractColumn,
   type InputContract,
} from "./contract";
import { currentRelease } from "./release";
import { SERVER_VERSION } from "../../version";
import { releaseSpelling } from "../materialization/domain/native_synonyms";

/** Whether `a` and `b` fold to one spelling on `dialect`. */
function sameTypeOnDialect(
   a: string,
   b: string,
   dialect: string | undefined,
): boolean {
   return releaseSpelling(a, dialect) === releaseSpelling(b, dialect);
}

type Side = { type: string; numberKind?: string; nativeType?: string };

/** One column captured as `before` and read now as `after`, on `dialect`. */
function check(
   dialect: string | undefined,
   before: Side,
   after: Side | undefined,
): string[] {
   const schema = (s: Side | undefined) => ({
      type: "table",
      name: "t",
      ...(dialect ? { dialect } : {}),
      tablePath: "t",
      connection: "c",
      fields: s
         ? [
              {
                 name: "x",
                 type: s.type,
                 ...(s.numberKind ? { numberType: s.numberKind } : {}),
              },
           ]
         : [],
   });
   const input = {
      connectionName: "c",
      handle: "t",
      kind: "table",
      origin: "inferred",
      columns: [{ name: "x", ...before } as ContractColumn],
      schema: schema(before),
   } as InputContract;
   return checkInferred(
      input,
      {
         schema: schema(after),
         nativeTypes: new Map(
            after?.nativeType ? [["x", after.nativeType]] : [],
         ),
      },
      ["s"],
   ).map((f) => `${f.code}:${f.severity}`);
}

const REMAPPED = ["load-type-field-remapped:warn"];
const MISMATCH = ["load-type-field-mismatch:error"];

describe("a difference only a release's reading makes", () => {
   it("is reported as remapped, not refused: a native synonym on its dialect", () => {
      expect(
         check(
            "postgres",
            { type: "timestamptz", nativeType: "TIMESTAMPTZ" },
            { type: "timestamptz", nativeType: "timestamp with time zone" },
         ),
      ).toEqual(REMAPPED);
      expect(
         check(
            "standardsql",
            { type: "number", numberKind: "bigint", nativeType: "INT64" },
            { type: "number", numberKind: "bigint", nativeType: "INTEGER" },
         ),
      ).toEqual(REMAPPED);
      expect(
         check(
            "standardsql",
            { type: "number", numberKind: "float", nativeType: "NUMERIC" },
            {
               type: "number",
               numberKind: "float",
               nativeType: "NUMERIC(38,9)",
            },
         ),
      ).toEqual(REMAPPED);
   });

   it("is reported as remapped: a number kind or zoned timestamp over one native type", () => {
      // bigint -> integer over one BIGINT: the release's mapping, not a narrowing.
      expect(
         check(
            "duckdb",
            { type: "number", numberKind: "bigint", nativeType: "BIGINT" },
            { type: "number", numberKind: "integer", nativeType: "int8" },
         ),
      ).toEqual(REMAPPED);
      expect(
         check(
            "duckdb",
            { type: "timestamp", nativeType: "TIMESTAMP WITH TIME ZONE" },
            { type: "timestamptz", nativeType: "TIMESTAMPTZ" },
         ),
      ).toEqual(REMAPPED);
   });

   it("is reported as remapped: a sql native column this release reads as a type of its own", () => {
      // A release that maps HUGEINT to a number reads the same column.
      expect(
         check(
            "duckdb",
            { type: "sql native", nativeType: "HUGEINT" },
            { type: "number", numberKind: "bigint", nativeType: "hugeint" },
         ),
      ).toEqual(REMAPPED);
      // Over another native type, it is a change.
      expect(
         check(
            "duckdb",
            { type: "sql native", nativeType: "HUGEINT" },
            { type: "number", numberKind: "bigint", nativeType: "BIGINT" },
         ),
      ).toEqual(MISMATCH);
      // With no native type read now, nothing shows the table is unchanged.
      expect(
         check(
            "duckdb",
            { type: "sql native", nativeType: "HUGEINT" },
            { type: "number", numberKind: "bigint" },
         ),
      ).toEqual(MISMATCH);
   });

   it("is reported as remapped: a typed column this release reads back as sql native", () => {
      // A rollback across a Malloy release that came to understand HUGEINT.
      expect(
         check(
            "duckdb",
            { type: "number", numberKind: "bigint", nativeType: "HUGEINT" },
            { type: "sql native", nativeType: "hugeint" },
         ),
      ).toEqual(REMAPPED);
      expect(
         check(
            "duckdb",
            { type: "number", numberKind: "bigint", nativeType: "HUGEINT" },
            { type: "sql native", nativeType: "UHUGEINT" },
         ),
      ).toEqual(MISMATCH);
      expect(
         check(
            "duckdb",
            { type: "number", numberKind: "bigint" },
            { type: "sql native", nativeType: "HUGEINT" },
         ),
      ).toEqual(MISMATCH);
   });

   describe("a record's or an array's member read as sql native or a type of its own", () => {
      type Member = { type: string; numberType?: string; rawType?: string };
      const column = (kind: "record" | "array", m: Member) =>
         kind === "record"
            ? {
                 name: "payload",
                 type: "record",
                 join: "one",
                 fields: [{ name: "h", ...m }],
              }
            : {
                 name: "payload",
                 type: "array",
                 join: "many",
                 elementTypeDef: { type: "record_element" },
                 fields: [{ name: "h", ...m }],
              };
      const codes = (
         kind: "record" | "array",
         before: Member,
         after: Member,
         natives?: [string, string],
      ) =>
         checkInferred(
            {
               connectionName: "c",
               handle: "t",
               kind: "table",
               origin: "inferred",
               columns: [
                  {
                     name: "payload",
                     type: kind,
                     ...(natives ? { nativeType: natives[0] } : {}),
                  },
               ],
               schema: {
                  type: "table",
                  dialect: "duckdb",
                  fields: [column(kind, before)],
               },
            } as InputContract,
            {
               schema: { dialect: "duckdb", fields: [column(kind, after)] },
               ...(natives
                  ? { nativeTypes: new Map([["payload", natives[1]]]) }
                  : {}),
            },
            ["s"],
         ).map((f) => f.code);
      const native: Member = { type: "sql native", rawType: "HUGEINT" };
      const typed: Member = { type: "number", numberType: "bigint" };
      const typedRaw: Member = { ...typed, rawType: "hugeint" };

      for (const kind of ["record", "array"] as const) {
         const wrap = (t: string) =>
            kind === "record" ? `STRUCT(h ${t})` : `STRUCT(h ${t})[]`;
         it(`remaps a ${kind} member in both directions over the column's one native type`, () => {
            const same: [string, string] = [wrap("HUGEINT"), wrap("hugeint")];
            expect(codes(kind, native, typed, same)).toEqual([
               "load-type-field-remapped",
            ]);
            expect(codes(kind, typed, native, same)).toEqual([
               "load-type-field-remapped",
            ]);
         });

         it(`remaps a ${kind} member in both directions when its raw type shows one native type`, () => {
            expect(codes(kind, native, typedRaw)).toEqual([
               "load-type-field-remapped",
            ]);
            expect(codes(kind, typedRaw, native)).toEqual([
               "load-type-field-remapped",
            ]);
         });

         it(`still refuses a ${kind} member over another native type, or with none read`, () => {
            expect(
               codes(kind, native, typed, [wrap("HUGEINT"), wrap("BIGINT")]),
            ).toEqual(["load-type-field-mismatch"]);
            expect(
               codes(kind, native, { ...typed, rawType: "BIGINT" }),
            ).toEqual(["load-type-field-mismatch"]);
            expect(codes(kind, native, typed)).toEqual([
               "load-type-field-mismatch",
            ]);
            expect(codes(kind, typed, native)).toEqual([
               "load-type-field-mismatch",
            ]);
         });
      }
   });

   it("refuses a member gone or renamed, though the column's native type reads alike", () => {
      const record = (members: { name: string; type: string }[]) => ({
         name: "payload",
         type: "record",
         join: "one",
         fields: members,
      });
      const native = "STRUCT(h HUGEINT)";
      const codes = (after: { name: string; type: string }[]) =>
         checkInferred(
            {
               connectionName: "c",
               handle: "t",
               kind: "table",
               origin: "inferred",
               columns: [
                  { name: "payload", type: "record", nativeType: native },
               ],
               schema: {
                  type: "table",
                  dialect: "duckdb",
                  fields: [record([{ name: "h", type: "sql native" }])],
               },
            } as InputContract,
            {
               schema: { dialect: "duckdb", fields: [record(after)] },
               nativeTypes: new Map([["payload", native]]),
            },
            ["s"],
         ).map((f) => f.code);
      // The same member read another way is the release's.
      expect(codes([{ name: "h", type: "number" }])).toEqual([
         "load-type-field-remapped",
      ]);
      expect(codes([{ name: "g", type: "sql native" }])).toEqual([
         "load-type-field-mismatch",
      ]);
      expect(codes([])).toEqual(["load-type-field-mismatch"]);
   });

   it("is reported as remapped: a nested raw type in another case or synonym", () => {
      const record = (raw: string) => ({
         name: "payload",
         type: "record",
         join: "one",
         fields: [{ name: "h", type: "sql native", rawType: raw }],
      });
      const input = {
         connectionName: "c",
         handle: "t",
         kind: "table",
         origin: "inferred",
         columns: [{ name: "payload", type: "record" }],
         schema: {
            type: "table",
            dialect: "duckdb",
            fields: [record("HUGEINT")],
         },
      } as InputContract;
      const codes = (raw: string) =>
         checkInferred(
            input,
            { schema: { dialect: "duckdb", fields: [record(raw)] } },
            ["s"],
         ).map((f) => f.code);
      expect(codes("HUGEINT")).toEqual([]);
      expect(codes("hugeint")).toEqual(["load-type-field-remapped"]);
      expect(codes("INT128")).toEqual(["load-type-field-remapped"]);
      expect(codes("UHUGEINT")).toEqual(["load-type-field-mismatch"]);
   });

   it("names the capturing release and this one, and refuses nothing", () => {
      const findings = checkInferred(
         {
            connectionName: "c",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [{ name: "x", type: "boolean", nativeType: "BOOL" }],
            schema: {
               dialect: "standardsql",
               fields: [{ name: "x", type: "boolean" }],
            },
         },
         {
            schema: {
               dialect: "standardsql",
               fields: [{ name: "x", type: "boolean" }],
            },
            nativeTypes: new Map([["x", "BOOLEAN"]]),
         },
         ["s"],
         ["s"],
         { publisher: "0.25.0", malloy: "0.0.442" },
      );
      expect(findings).toHaveLength(1);
      expect(findings[0].severity).toBe("warn");
      expect(findings[0].cause).toBe("contract");
      expect(findings[0].detail?.capturedBy).toEqual({
         publisher: "0.25.0",
         malloy: "0.0.442",
      });
      expect(findings[0].why).toContain("Captured by Publisher 0.25.0");
      expect(findings[0].why).toContain(`read by Publisher ${SERVER_VERSION}`);
   });
});

describe("a real change", () => {
   it("still refuses: a column gone, another type family, a narrowing", () => {
      expect(
         check(
            "postgres",
            { type: "number", numberKind: "integer", nativeType: "integer" },
            undefined,
         ),
      ).toEqual(["load-type-field-missing:error"]);
      expect(
         check(
            "postgres",
            { type: "number", numberKind: "integer", nativeType: "integer" },
            { type: "string", nativeType: "integer" },
         ),
      ).toEqual(MISMATCH);
      expect(
         check(
            "postgres",
            { type: "number", numberKind: "bigint", nativeType: "bigint" },
            { type: "number", numberKind: "integer", nativeType: "int4" },
         ),
      ).toEqual(MISMATCH);
      // timestamp and date are two families, though one native type.
      expect(
         check(
            "duckdb",
            { type: "timestamp", nativeType: "TIMESTAMP" },
            { type: "date", nativeType: "TIMESTAMP" },
         ),
      ).toEqual(MISMATCH);
   });

   it("still refuses a synonym of another dialect, or with no dialect", () => {
      // Postgres's bare NUMERIC is unconstrained, not BigQuery's (38,9).
      expect(
         check(
            "postgres",
            { type: "number", numberKind: "float", nativeType: "NUMERIC" },
            {
               type: "number",
               numberKind: "float",
               nativeType: "NUMERIC(38,9)",
            },
         ),
      ).toEqual(MISMATCH);
      expect(
         check(
            undefined,
            { type: "number", numberKind: "bigint", nativeType: "INT64" },
            { type: "number", numberKind: "bigint", nativeType: "INTEGER" },
         ),
      ).toEqual(MISMATCH);
   });

   it("still refuses a number kind change with no native type to show it is the release's", () => {
      expect(
         check(
            "duckdb",
            { type: "number", numberKind: "float" },
            { type: "number", numberKind: "integer" },
         ),
      ).toEqual(MISMATCH);
      expect(
         check("duckdb", { type: "timestamp" }, { type: "timestamptz" }),
      ).toEqual(MISMATCH);
   });

   it("still widens: a widening across a synonym is a widening", () => {
      expect(
         check(
            "postgres",
            { type: "number", numberKind: "integer", nativeType: "int4" },
            { type: "number", numberKind: "integer", nativeType: "int8" },
         ),
      ).toEqual(["load-type-field-widened:warn"]);
   });
});

describe("the native synonym table", () => {
   it("folds each dialect's own synonyms, defaults and spellings", () => {
      for (const [dialect, a, b] of [
         ["postgres", "timestamp(3) with time zone", "TIMESTAMPTZ(3)"],
         ["postgres", "timestamp", "timestamp(6) without time zone"],
         ["standardsql", "STRUCT<a INTEGER>", "STRUCT<a INT64>"],
         ["snowflake", "TEXT", "VARCHAR(16777216)"],
         ["snowflake", "TIMESTAMP", "TIMESTAMP_NTZ(9)"],
         ["duckdb", 'STRUCT("a" INT)', "STRUCT(a INTEGER)"],
         ["mysql", "int(10) unsigned", "int unsigned"],
         ["mysql", "tinyint(1)", "bool"],
         ["databricks", "struct<a:int>", "STRUCT<a: INTEGER>"],
         ["trino", "timestamp(3) with time zone", "timestamp with time zone"],
         ["sqlserver", "numeric(18,0)", "decimal"],
      ]) {
         expect(`${dialect} ${a} ${sameTypeOnDialect(a, b, dialect)}`).toBe(
            `${dialect} ${a} true`,
         );
      }
   });

   it("never folds two types that hold different values", () => {
      for (const [dialect, a, b] of [
         ["postgres", "numeric", "numeric(38,9)"],
         // A bare BIGNUMERIC holds about 5.79e38; (76,38) about 1e38.
         ["standardsql", "BIGNUMERIC", "BIGNUMERIC(76,38)"],
         ["postgres", "varchar", "varchar(255)"],
         ["mysql", "int unsigned", "int"],
         ["mysql", "tinyint(2)", "boolean"],
         ["sqlserver", "timestamp", "datetime2"],
         ["snowflake", "TIMESTAMP_TZ", "TIMESTAMP_NTZ"],
         ["duckdb", "STRUCT(a INTEGER)", "STRUCT(b INTEGER)"],
         ["duckdb", "ENUM('INT')", "ENUM('INTEGER')"],
         // A phrase inside a label is the label's, never a type's spelling.
         ["duckdb", "ENUM('DOUBLE PRECISION')", "ENUM('DOUBLE')"],
         ["postgres", "ENUM('character varying')", "ENUM('varchar')"],
         // A label's case is its own.
         ["duckdb", "ENUM('a')", "ENUM('A')"],
         // A DuckDB GEOMETRY's CRS is part of an input's type.
         ["duckdb", "GEOMETRY('OGC:CRS84')", "GEOMETRY"],
      ]) {
         expect(`${dialect} ${a} ${sameTypeOnDialect(a, b, dialect)}`).toBe(
            `${dialect} ${a} false`,
         );
      }
   });

   it("folds only case and spacing on a dialect it does not know", () => {
      expect(releaseSpelling("int8 [ ]", "unknown")).toBe("INT8[]");
      expect(sameTypeOnDialect("INT8", "BIGINT", undefined)).toBe(false);
   });
});

describe("the capturing release", () => {
   it("is recorded in a contract a load captures", () => {
      const contract = buildContract([], {} as never, new Date(0), {
         publisher: "0.26.0",
         malloy: "0.0.442",
      });
      expect(contract.formatVersion).toBe(1);
      expect(contract.capturedBy).toEqual({
         publisher: "0.26.0",
         malloy: "0.0.442",
      });
      expect(decodeContract(JSON.parse(JSON.stringify(contract)))).toEqual(
         contract,
      );
      expect(currentRelease().publisher).toBe(SERVER_VERSION);
      expect(currentRelease().malloy).toMatch(/^\d+\.\d+\.\d+/);
   });

   it("is absent from an old contract, which still reads, at format 1", () => {
      const old = {
         formatVersion: 1 as const,
         capturedAt: "2026-12-06T00:00:00.000Z",
         inputs: [],
      };
      expect(decodeContract(old)).toEqual(old);
   });

   it("is dropped, never refused, when it does not read as a release", () => {
      for (const capturedBy of [
         "0.25.0",
         { publisher: 7 },
         { publisher: "0.26.0", malloy: "x y" },
         { publisher: "a".repeat(65) },
      ]) {
         const decoded = decodeContract({
            formatVersion: 1,
            capturedAt: "2026-12-06T00:00:00.000Z",
            capturedBy,
            inputs: [],
         });
         expect(decoded.capturedBy).toBeUndefined();
      }
      expect(
         decodeContract({
            formatVersion: 1,
            capturedAt: "2026-12-06T00:00:00.000Z",
            capturedBy: { publisher: "0.26.0", extra: "x" },
            inputs: [],
         }).capturedBy,
      ).toEqual({ publisher: "0.26.0" });
   });
});

describe("a nested or remapped reading the native read cannot vouch for", () => {
   /** One column `x`, captured as `before` and read as `after`. */
   const codes = (
      before: { dialect: string; field: object; native?: string },
      after: { dialect: string; field: object; native?: string },
   ) =>
      checkInferred(
         {
            connectionName: "c",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [
               {
                  name: "x",
                  ...(before.field as { type: string }),
                  ...(before.native ? { nativeType: before.native } : {}),
               } as ContractColumn,
            ],
            schema: {
               type: "table",
               dialect: before.dialect,
               fields: [{ name: "x", ...before.field }],
            },
         } as InputContract,
         {
            schema: {
               type: "table",
               dialect: after.dialect,
               fields: [{ name: "x", ...after.field }],
            },
            ...(after.native
               ? { nativeTypes: new Map([["x", after.native]]) }
               : {}),
         },
         ["s"],
      ).map((f) => f.code);
   const record = (...members: object[]) => ({
      type: "record",
      join: "one",
      fields: members,
   });
   const sf = (field: object, native: string) => ({
      dialect: "snowflake",
      field,
      native,
   });

   it("takes a Snowflake OBJECT with a member fewer, or of another type, for another sample", () => {
      const a = { name: "a", type: "number", numberType: "float" };
      const b = { name: "b", type: "string" };
      expect(
         codes(sf(record(a, b), "OBJECT"), sf(record(a), "OBJECT")),
      ).toEqual([]);
      expect(
         codes(
            sf(record(a, b), "OBJECT"),
            sf(record({ ...a, type: "string" }, b), "OBJECT"),
         ),
      ).toEqual([]);
   });

   it("refuses a Databricks ARRAY whose element type changed", () => {
      const array = (element: string) => ({
         type: "array",
         join: "many",
         elementTypeDef: { type: element },
      });
      expect(
         codes(
            { dialect: "databricks", field: array("number"), native: "ARRAY" },
            { dialect: "databricks", field: array("string"), native: "ARRAY" },
         ),
      ).toEqual(["load-type-field-mismatch"]);
   });

   it("takes a Snowflake VARIANT record read as sql native for another sample", () => {
      expect(
         codes(
            sf(record({ name: "a", type: "string" }), "VARIANT"),
            sf({ type: "sql native", rawType: "VARIANT" }, "VARIANT"),
         ),
      ).toEqual([]);
      expect(
         codes(
            sf(record({ name: "a", type: "string" }), "VARIANT"),
            sf({ type: "string" }, "VARCHAR"),
         ),
      ).toEqual(["load-type-field-mismatch"]);
   });

   it("refuses another number kind on a dialect whose native read is not exact", () => {
      expect(
         codes(
            sf({ type: "number", numberType: "bigint" }, "NUMBER(38,0)"),
            sf({ type: "number", numberType: "integer" }, "NUMBER(38,0)"),
         ),
      ).toEqual(["load-type-field-mismatch"]);
   });

   it("remaps a DuckDB record read as sql native over a STRUCT that spells its members", () => {
      const duck = (field: object, native: string) => ({
         dialect: "duckdb",
         field,
         native,
      });
      expect(
         codes(
            duck(record({ name: "a", type: "number" }), "STRUCT(a HUGEINT)"),
            duck(
               { type: "sql native", rawType: "STRUCT(a HUGEINT)" },
               "STRUCT(a hugeint)",
            ),
         ),
      ).toEqual(["load-type-field-remapped"]);
   });

   it("folds no synonym across a change of dialect: BigQuery INT64 is not Postgres int4", () => {
      expect(
         codes(
            {
               dialect: "standardsql",
               field: { type: "number", numberType: "bigint" },
               native: "INT64",
            },
            {
               dialect: "postgres",
               field: { type: "number", numberType: "bigint" },
               native: "INTEGER",
            },
         ),
      ).toEqual(["load-type-field-mismatch"]);
   });
});

describe("whether a native type spells its members", () => {
   it("is true only for a nested type that names them", () => {
      for (const t of [
         "STRUCT(a INTEGER)",
         "STRUCT<a INT64, b STRING>",
         "struct<a:int>",
         "ROW(a integer)",
         "OBJECT(a NUMBER)",
         "ARRAY<INT64>",
         "MAP(VARCHAR, INTEGER)",
         "INTEGER[]",
         "character varying(255)[]",
         "timestamp with time zone[]",
         "STRUCT(k VARCHAR, v BIGINT)[]",
      ]) {
         expect(`${t} ${spellsMembers(t)}`).toBe(`${t} true`);
      }
      for (const t of [
         "STRUCT",
         "ARRAY",
         "OBJECT",
         "VARIANT",
         "STRUCT()",
         "ARRAY<>",
         "record",
         "address[]",
         "ARRAY[]",
         "STRUCT[]",
      ]) {
         expect(`${t} ${spellsMembers(t)}`).toBe(`${t} false`);
      }
   });

   it("refuses a member change on an exact dialect when the column's native type is bare", () => {
      // DuckDB reads its native types whole, but a bare STRUCT on both
      // sides names no member: the retyped member is a change.
      const column = (member: object) => ({
         name: "x",
         type: "record",
         join: "one",
         fields: [{ name: "a", ...member }],
      });
      const findings = checkInferred(
         {
            connectionName: "c",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [{ name: "x", type: "record", nativeType: "STRUCT" }],
            schema: {
               type: "table",
               dialect: "duckdb",
               fields: [column({ type: "number", numberType: "integer" })],
            },
         } as InputContract,
         {
            schema: {
               type: "table",
               dialect: "duckdb",
               fields: [column({ type: "string" })],
            },
            nativeTypes: new Map([["x", "STRUCT"]]),
         },
         ["s"],
      );
      expect(findings.map((f) => f.code)).toEqual(["load-type-field-mismatch"]);
   });

   it("refuses another number kind on MySQL, whose native read is not whole", () => {
      const schema = (numberType: string) => ({
         type: "table",
         dialect: "mysql",
         fields: [{ name: "x", type: "number", numberType }],
      });
      const findings = checkInferred(
         {
            connectionName: "c",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [
               {
                  name: "x",
                  type: "number",
                  numberKind: "bigint",
                  nativeType: "int",
               },
            ],
            schema: schema("bigint"),
         } as InputContract,
         {
            schema: schema("integer"),
            nativeTypes: new Map([["x", "int"]]),
         },
         ["s"],
      );
      expect(findings.map((f) => f.code)).toEqual(["load-type-field-mismatch"]);
   });
});
