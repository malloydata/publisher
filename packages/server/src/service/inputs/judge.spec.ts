// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { ContractColumn, InputContract } from "./contract";
import {
   type ConnectionNow,
   judge,
   type Observation,
   type ObservedColumn,
} from "./judge";

const ID: ContractColumn = {
   name: "id",
   type: "number",
   numberKind: "integer",
   nativeType: "INTEGER",
};
const DAY: ContractColumn = { name: "day", type: "date", nativeType: "DATE" };

const inputOf = (...columns: ContractColumn[]): InputContract => ({
   connectionName: "warehouse",
   handle: "orders",
   kind: "table",
   origin: "inferred",
   columns,
   schema: { dialect: "duckdb" },
});
const NOW: ConnectionNow = {
   identity: "a",
   dialect: "duckdb",
   readerVersion: 1,
};
const seen = (types: Record<string, string>): Observation => ({
   connectionIdentity: "a",
   readerVersion: 1,
   checkedAt: new Date(0),
   columns: Object.entries(types).map(([name, nativeType]) => ({
      name,
      nativeType,
   })),
});
const BOUND = { state: "bound", widened: [] as string[] } as const;
const WAITING = { state: "waiting" } as const;

describe("judge", () => {
   it("binds an input whose columns are as the contract has them", () => {
      expect(
         judge(inputOf(ID, DAY), seen({ id: "INTEGER", day: "DATE" }), NOW),
      ).toEqual(BOUND);
   });

   it("lets a column be added, renamed by case alone, or spelled otherwise", () => {
      expect(
         judge(
            inputOf(ID, DAY),
            seen({ ID: "int", day: "DATE", x: "BLOB" }),
            NOW,
         ),
      ).toEqual(BOUND);
   });

   it("names each column that is gone or has another type", () => {
      expect(judge(inputOf(ID, DAY), seen({ day: "TIMESTAMP" }), NOW)).toEqual({
         state: "broken",
         finding: {
            kind: "columns",
            columns: [
               { name: "id", expected: "INTEGER" },
               { name: "day", expected: "DATE", found: "TIMESTAMP" },
            ],
         },
      });
   });

   it("binds a wider type that loses nothing, and names it", () => {
      expect(judge(inputOf(ID), seen({ id: "BIGINT" }), NOW)).toEqual({
         state: "bound",
         widened: ["id"],
      });
      const big = inputOf({ ...ID, nativeType: "BIGINT" });
      expect(judge(big, seen({ id: "INTEGER" }), NOW).state).toBe("broken");
   });

   it("is broken when the last finished check found no table to read", () => {
      const gone = { ...seen({}), columns: undefined };
      expect(judge(inputOf(ID), gone, NOW)).toEqual({
         state: "broken",
         finding: { kind: "gone" },
      });
   });

   it("waits while no finished check counts", () => {
      const passed = seen({ id: "INTEGER" });
      const input = inputOf(ID);
      const unfinished = { ...passed, checkedAt: undefined };
      expect(judge(input, undefined, NOW)).toEqual(WAITING);
      expect(judge(input, unfinished, NOW)).toEqual(WAITING);
      for (const changed of [{ identity: "b" }, { readerVersion: 2 }]) {
         expect(judge(input, passed, { ...NOW, ...changed })).toEqual(WAITING);
      }
   });

   it("sees from the settings alone a connection removed or of another dialect", () => {
      const passed = seen({ id: "INTEGER" });
      expect(judge(inputOf(ID), passed, { removed: true })).toEqual({
         state: "broken",
         finding: { kind: "connection_removed" },
      });
      expect(
         judge(inputOf(ID), undefined, { ...NOW, dialect: "postgres" }),
      ).toEqual({
         state: "broken",
         finding: {
            kind: "dialect_changed",
            expected: "duckdb",
            found: "postgres",
         },
      });
   });

   it("compares as text a type whose text is no type name", () => {
      const nativeText = "ENUM('it''s', 'b')";
      const mood = inputOf({ name: "mood", type: "string", nativeText });
      const found = "ENUM('it''s', 'B')";
      expect(judge(mood, seen({ mood: nativeText }), NOW)).toEqual(BOUND);
      expect(judge(mood, seen({ mood: found }), NOW)).toEqual({
         state: "broken",
         finding: {
            kind: "columns",
            columns: [{ name: "mood", expected: nativeText, found }],
         },
      });
   });

   it("misses no column that Malloy adds to a BigQuery table", () => {
      const added = ["_TABLE_SUFFIX", "_PARTITIONTIME", "_PARTITIONDATE"].map(
         (name) => ({ name, type: "string" }),
      );
      const on = (dialect: string) =>
         judge(
            {
               ...inputOf({ name: "id", type: "number" }, ...added),
               schema: { dialect },
            },
            seen({ id: "INT64" }),
            { ...NOW, dialect },
         );
      expect(on("standardsql")).toEqual(BOUND);
      expect(on("duckdb").state).toBe("waiting");
   });

   it("compares Malloy's types where the contract has no native one", () => {
      const total = (numberKind: "integer" | "float") =>
         inputOf({ name: "total", type: "number", numberKind });
      const read = (type: string) => seen({ total: type });
      expect(judge(total("float"), read("DOUBLE"), NOW)).toEqual(BOUND);
      expect(judge(total("integer"), read("BIGINT"), NOW)).toEqual({
         state: "bound",
         widened: ["total"],
      });
      expect(judge(total("integer"), read("DOUBLE"), NOW).state).toBe("broken");
      expect(judge(total("integer"), read("VARCHAR"), NOW)).toEqual({
         state: "broken",
         finding: {
            kind: "columns",
            columns: [{ name: "total", expected: "integer", found: "VARCHAR" }],
         },
      });
   });

   it("compares Malloy's types where only those were read, and says so", () => {
      const read = (...columns: ObservedColumn[]): Observation => ({
         ...seen({}),
         columns,
      });
      const id = (numberKind: "integer" | "bigint" | "float") =>
         read({ name: "id", type: "number", numberKind });
      for (const native of [
         { nativeType: "INTEGER" },
         { nativeType: undefined },
         { nativeType: undefined, nativeText: "ENUM('a')" },
      ]) {
         const input = inputOf({ ...ID, ...native });
         expect(judge(input, id("integer"), NOW)).toEqual(BOUND);
         expect(judge(input, id("bigint"), NOW)).toEqual({
            ...BOUND,
            widened: ["id"],
         });
         expect(judge(input, id("float"), NOW)).toEqual({
            state: "broken",
            finding: {
               kind: "columns",
               columns: [{ name: "id", expected: "integer", found: "float" }],
            },
         });
      }
      // Of another login, it counts for nothing.
      expect(
         judge(inputOf(ID), id("integer"), { ...NOW, identity: "b" }),
      ).toEqual(WAITING);
      expect(judge(inputOf(ID, DAY), id("integer"), NOW)).toMatchObject({
         finding: { columns: [{ name: "day", expected: "DATE" }] },
      });
   });

   it("waits for a column that the catalog hid at the publish, until Malloy looked for it", () => {
      const hidden = { name: "hidden", type: "string" };
      const input = inputOf(ID, hidden);
      const id = { name: "id", nativeType: "INTEGER" };
      const over = (...columns: ObservedColumn[]) =>
         judge(input, { ...seen({}), columns }, NOW);
      expect(over(id)).toEqual({ state: "waiting", notLookedFor: true });
      expect(over(id, hidden)).toEqual(BOUND);
      // Another that the catalog hides, kept from an earlier check.
      expect(over(id, { name: "other", type: "string" })).toEqual({
         state: "waiting",
         notLookedFor: true,
      });
      expect(over({ ...id, type: "number" })).toEqual({
         state: "broken",
         finding: {
            kind: "columns",
            columns: [{ name: "hidden", expected: "string" }],
         },
      });
      // What is surely gone comes first, and a describe hides nothing.
      expect(over({ ...id, nativeType: "DATE" }).state).toBe("broken");
      expect(
         judge({ ...input, kind: "sql" }, seen({ id: "INTEGER" }), NOW).state,
      ).toBe("broken");
   });

   it("takes no other sample of a Snowflake VARIANT for a change", () => {
      const state = (
         want: string,
         type: string,
         dialect: string,
         nativeType: string | undefined = "VARIANT",
      ) =>
         judge(
            {
               ...inputOf({ name: "v", type: want, nativeType }),
               schema: { dialect },
            },
            { ...seen({}), columns: [{ name: "v", type }] },
            { ...NOW, dialect },
         ).state;
      expect(state("record", "sql native", "snowflake")).toBe("bound");
      expect(state("string", "date", "snowflake")).toBe("bound");
      for (const now of ["date", "record"]) {
         expect(state("string", now, "snowflake", "VARCHAR")).toBe("broken");
      }
      expect(state("record", "sql native", "duckdb")).toBe("broken");
   });

   it("does not compare Malloy's own word for a text's type with the database's", () => {
      // As 0.30.x captured it: Malloy keeps no size.
      const code = {
         name: "code",
         type: "sql native",
         nativeType: "varbinary",
      };
      const input = (kind: "sql" | "table"): InputContract => ({
         ...inputOf(code),
         kind,
         schema: {
            dialect: "mysql",
            fields: [
               { name: "code", type: "sql native", rawType: "varbinary" },
            ],
         },
      });
      const state = (kind: "sql" | "table", type: string) =>
         judge(input(kind), seen({ code: type }), { ...NOW, dialect: "mysql" })
            .state;
      expect(state("sql", "varbinary(16)")).toBe("bound");
      expect(state("sql", "int")).toBe("broken");
      expect(state("table", "blob")).toBe("broken");
   });

   it("lets a type that Malloy cannot name from its text pass there", () => {
      const tags = inputOf({ name: "tags", type: "array" });
      for (const type of ["VARCHAR[]", "STRUCT(a INTEGER)", "UUID"]) {
         expect(judge(tags, seen({ tags: type }), NOW)).toEqual(BOUND);
      }
   });
});
