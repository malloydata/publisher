// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Hand-written columns, one rule each. The same rules over real files, and a
// contract a real v0.29.6 captured, are in release_skew.spec.ts.
import { describe, expect, it } from "bun:test";
import { DuckDBDialect, mkFieldDef } from "@malloydata/malloy";
import { checkInferred } from "./binding_check";
import type { InputContract } from "./contract";
import { contractColumnOf } from "./contract";
import { alignDuckdbTypes } from "./duckdb_contract_types";
import { judge } from "./judge";

const DIALECT = new DuckDBDialect();
const PARQUET = "'data/x.parquet'";
const JSON_FILE = "'data/x.json'";
const TABLE = "main.x";

/** A one-column schema, as Malloy reads DuckDB's `type`. */
const schemaOf = (type: string) => ({
   type: "table",
   dialect: "duckdb",
   fields: [mkFieldDef(DIALECT.parseDuckDBType(type), "c")],
});

const inputOf = (type: string, handle: string): InputContract => {
   const schema = schemaOf(type);
   return {
      connectionName: "duckdb",
      handle,
      kind: "table",
      origin: "inferred",
      columns: [contractColumnOf(schema.fields[0], type)!],
      schema,
   };
};

/** The codes of a column captured as `before` and read as `now`. */
const codes = (before: string, now: string, handle = PARQUET) =>
   checkInferred(
      inputOf(before, handle),
      { schema: schemaOf(now), nativeTypes: new Map([["c", now]]) },
      ["s"],
   ).map((f) => f.code);

const ZONED = "TIMESTAMP WITH TIME ZONE";
const CHANGED = ["load-type-field-mismatch"];

const SAME: [before: string, now: string, handle?: string][] = [
   [ZONED, "TIMESTAMPTZ_NS"],
   [`${ZONED}[]`, "TIMESTAMPTZ_NS[]"],
   [
      `STRUCT(a ${ZONED}, TIMESTAMPTZ_NS INTEGER)[]`,
      "STRUCT(a TIMESTAMPTZ_NS, TIMESTAMPTZ_NS INTEGER)[]",
   ],
   [`MAP(VARCHAR, ${ZONED})`, "MAP(VARCHAR, TIMESTAMPTZ_NS)"],
   ["INTEGER", '"NULL"'],
   ["INTEGER[]", '"NULL"[]'],
   ["STRUCT(a INTEGER, b BIGINT)", 'STRUCT(a "NULL", b BIGINT)'],
   ["STRUCT(a INTEGER)[]", 'STRUCT(a "NULL")[]'],
   ["MAP(INTEGER, INTEGER)", 'MAP("NULL", "NULL")'],
   ["JSON", '"NULL"', JSON_FILE],
   ["JSON[]", '"NULL"[]', JSON_FILE],
   ["STRUCT(x JSON, l JSON[])", 'STRUCT(x "NULL", l JSON[])', JSON_FILE],
   ["MAP(VARCHAR, JSON)", 'MAP(VARCHAR, "NULL")', JSON_FILE],
   ["TIME", "TIME_NS"],
];

const CHANGES: [before: string, now: string, handle?: string][] = [
   ["VARCHAR", "TIMESTAMPTZ_NS"],
   ["TIMESTAMP", "TIMESTAMPTZ_NS"],
   ["DATE", "TIMESTAMPTZ_NS"],
   ["VARCHAR", '"NULL"'],
   ["BIGINT", '"NULL"', JSON_FILE],
   ["JSON", "BIGINT", JSON_FILE],
   ["JSON", "VARCHAR", JSON_FILE],
   ["INTEGER", "VARCHAR"],
   ["STRUCT(a JSON)", "STRUCT(a VARCHAR)", JSON_FILE],
   ["STRUCT(a INTEGER, b BIGINT)", 'STRUCT(a "NULL", b VARCHAR)'],
   ["STRUCT(a INTEGER)", 'STRUCT(z "NULL")'],
   // A text column of times is text no longer.
   ["VARCHAR", ZONED, JSON_FILE],
   // A JSON file's time with a zone: a filter over it can let more rows through.
   ["TIMESTAMP", ZONED, JSON_FILE],
   ["STRUCT(a TIMESTAMP[])", `STRUCT(a ${ZONED}[])`, JSON_FILE],
   // In a table these are types of their own.
   ["TIMESTAMP", ZONED],
   ["TIMESTAMP", ZONED, TABLE],
   ["TIME", "TIME_NS", TABLE],
   ["TIME_NS", "TIME"],
   // An enum's label and a member's name are never a type.
   ["ENUM('INTEGER')", `ENUM('"NULL"')`],
   ["ENUM('TIMESTAMP WITH TIME ZONE')", "ENUM('TIMESTAMPTZ_NS')"],
   ['STRUCT("NULL" VARCHAR)', "STRUCT(INTEGER VARCHAR)"],
];

describe("a type DuckDB 2.0 names otherwise", () => {
   for (const [before, now, handle] of SAME) {
      it(`holds a contract's ${before} against ${now}`, () => {
         expect(codes(before, now, handle)).toEqual([]);
      });
   }

   it("holds a contract captured with 2.0's name against 1.x's", () => {
      for (const [before, now] of SAME.slice(0, 12)) {
         expect(codes(now, before)).toEqual([]);
      }
      expect(codes("TIMESTAMPTZ_NS", "TIMESTAMPTZ_NS")).toEqual([]);
   });
});

describe("a type that did change", () => {
   for (const [before, now, handle] of CHANGES) {
      it(`refuses ${before} read as ${now} in ${handle ?? PARQUET}`, () => {
         expect(codes(before, now, handle)).toEqual(CHANGED);
      });
   }
});

describe("what a declared type is checked against", () => {
   const read = (type: string, now: string, handle: string) => {
      const { schema: _, ...input } = inputOf(type, handle);
      const { live } = alignDuckdbTypes(
         { ...input, origin: "declared" },
         { schema: schemaOf(now) },
      );
      return (live.schema as { fields: { type: string }[] }).fields[0].type;
   };
   it("is the column as DuckDB 1.x named its type, where that is what it declares", () => {
      expect(read(ZONED, "TIMESTAMPTZ_NS", PARQUET)).toBe("timestamptz");
      expect(read("TIMESTAMP", ZONED, JSON_FILE)).toBe("timestamptz");
      expect(read(ZONED, ZONED, JSON_FILE)).toBe("timestamptz");
      expect(read("TIME", "TIME_NS", PARQUET)).toBe("string");
      expect(read("TIMESTAMPTZ_NS", "TIMESTAMPTZ_NS", PARQUET)).toBe(
         "sql native",
      );
   });
});

describe("the judge of a contract from DuckDB 1.x", () => {
   const release = { publisher: "0.29.6" };
   const verdict = (input: InputContract, now: string) => {
      const { state } = judge(
         input,
         {
            connectionIdentity: "one",
            readerVersion: 1,
            checkedAt: new Date(0),
            catalog: [{ name: "c", nativeType: now }],
         },
         { identity: "one", dialect: "duckdb", readerVersion: 1 },
         release,
      );
      return state;
   };
   const pairs = [...SAME, ...CHANGES];

   it("answers for a table as the binding check does", () => {
      for (const [before, now, handle = PARQUET] of pairs) {
         const refused = codes(before, now, handle).length > 0;
         expect([before, now, verdict(inputOf(before, handle), now)]).toEqual([
            before,
            now,
            refused ? "broken" : "bound",
         ]);
      }
   });

   it("answers for a .sql() text as the binding check does", () => {
      const seen = new Set<string>();
      for (const [before, now] of pairs) {
         const { fields } = schemaOf(before);
         const input: InputContract = {
            ...inputOf(before, "sql:1"),
            kind: "sql",
            selectStr: "SELECT 1",
            columns: [contractColumnOf(fields[0])!],
         };
         const found = checkInferred(
            input,
            { schema: schemaOf(now) },
            ["s"],
            [],
            release,
         );
         const expected = found.some((f) => f.severity === "error")
            ? "broken"
            : "bound";
         seen.add(expected);
         expect([before, now, verdict(input, now)]).toEqual([
            before,
            now,
            expected,
         ]);
      }
      expect([...seen].sort()).toEqual(["bound", "broken"]);
   });

   it("compares a declared type with the one that Malloy reads", () => {
      // A declaration has no captured schema.
      const declared = (type: string): InputContract => ({
         ...inputOf(type, "x"),
         schema: undefined,
         kind: "virtual",
         origin: "declared",
         columns: [contractColumnOf(schemaOf(type).fields[0])!],
      });
      expect(verdict(declared(ZONED), "TIMESTAMPTZ_NS")).toBe("bound");
      expect(verdict(declared("TIME"), "TIME_NS")).toBe("broken");
      expect(verdict(declared("INTEGER"), "BIGINT")).toBe("bound");
      expect(verdict(declared("TIMESTAMP"), ZONED)).toBe("broken");
   });
});
