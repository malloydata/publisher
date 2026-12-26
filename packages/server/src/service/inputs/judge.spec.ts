// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { ContractColumn, InputContract } from "./contract";
import {
   type ConnectionNow,
   judge as judgeBy,
   type Observation,
   type ObservedColumn,
} from "./judge";
import { foundBy } from "./observations";

/** Over a contract that this release captured. */
const judge = (
   ...args: [
      Parameters<typeof judgeBy>[0],
      Parameters<typeof judgeBy>[1],
      Parameters<typeof judgeBy>[2],
   ]
) => judgeBy(...args, { publisher: "0.31.0" });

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
   catalog: Object.entries(types).map(([name, nativeType]) => ({
      name,
      nativeType,
   })),
});
/** What a check that read `columns` leaves. */
const over = (...columns: ObservedColumn[]): Observation => ({
   connectionIdentity: "a",
   readerVersion: 1,
   checkedAt: new Date(0),
   ...foundBy({ columns }),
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
               { name: "id", expected: "INTEGER", unlisted: true },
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
      const gone = { ...seen({}), catalog: null, malloy: null };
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
      const id = (numberKind: "integer" | "bigint" | "float") =>
         over({ name: "id", type: "number", numberKind });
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
      const by = (seen: Observation) => judge(input, seen, NOW);
      const waits = { state: "waiting", notLookedFor: true } as const;
      expect(by(over(id))).toEqual(waits);
      expect(by(over({ ...id, type: "number" }, hidden))).toEqual(BOUND);
      const gone = {
         state: "broken",
         finding: {
            kind: "columns",
            columns: [{ name: "hidden", expected: "string" }],
         },
      };
      expect(by(over({ ...id, type: "number" }))).toEqual(gone as never);
      // What is left of an earlier read by Malloy says nothing of another.
      const other = over(id, { name: "other", type: "string" });
      expect(by({ ...other, old: "malloy" })).toEqual(waits);
      expect(by(other)).toEqual(gone as never);
      // Once its right is given, by the catalog, with no read by Malloy.
      expect(by(over(id, { name: "hidden", nativeType: "VARCHAR" }))).toEqual(
         BOUND,
      );
      expect(
         by(over(id, { name: "hidden", nativeType: "DATE" })),
      ).toMatchObject({ finding: { columns: [{ found: "DATE" }] } });
      // What is surely gone comes first, and a describe hides nothing.
      expect(by(over({ ...id, nativeType: "DATE" })).state).toBe("broken");
      expect(
         judge({ ...input, kind: "sql" }, seen({ id: "INTEGER" }), NOW),
      ).toEqual(gone as never);
   });

   it("refuses a contract with the database's type for a column no longer listed", () => {
      const id = { name: "id", nativeType: "INTEGER", type: "number" };
      const day = { name: "day", type: "date" };
      const refused = (unlisted?: true) => ({
         state: "broken",
         finding: {
            kind: "columns",
            columns: [
               { name: "day", expected: "DATE", ...(unlisted && { unlisted }) },
            ],
         },
      });
      const input = inputOf(ID, DAY);
      expect(judge(input, over(id, day), NOW)).toEqual(refused(true) as never);
      expect(judge(input, seen({ id: "INTEGER" }), NOW)).toEqual(
         refused(true) as never,
      );
      // Where Malloy lacks it too, it was dropped.
      expect(judge(input, over(id), NOW)).toEqual(refused() as never);
      expect(judge(inputOf(ID), over(id, day), NOW)).toEqual(BOUND);
   });

   it("keeps a decimal's own kind where only Malloy reads it now", () => {
      // The driver reads a decimal of scale 0 as a whole number, and its text
      // alone says float.
      const total: ContractColumn = {
         name: "total",
         type: "number",
         numberKind: "integer",
         nativeType: "decimal(10,0)",
      };
      for (const dialect of ["databricks", "trino"]) {
         const state = (numberKind: "integer" | "float") =>
            judge(
               { ...inputOf(total), schema: { dialect } },
               over({ name: "total", type: "number", numberKind }),
               { ...NOW, dialect },
            ).state;
         expect(state("integer")).toBe("bound");
         expect(state("float")).toBe("broken");
      }
   });

   it("takes no kind from a whole decimal's text where the contract has no native type", () => {
      const state = (
         kind: "sql" | "table",
         numberKind: "integer" | "float",
         nativeType: string,
      ) =>
         judge(
            {
               ...inputOf({ name: "total", type: "number", numberKind }),
               kind,
               schema: { dialect: "databricks" },
            },
            seen({ total: nativeType }),
            { ...NOW, dialect: "databricks" },
         ).state;
      for (const kind of ["sql", "table"] as const) {
         expect(state(kind, "integer", "decimal(10,0)")).toBe("bound");
         expect(state(kind, "integer", "decimal(38,0)")).toBe("bound");
         expect(state(kind, "float", "decimal(10,2)")).toBe("bound");
         expect(state(kind, "integer", "decimal(10,2)")).toBe("broken");
         expect(state(kind, "integer", "string")).toBe("broken");
      }
   });

   it("lets the database's type decide where both sides have it", () => {
      // The driver reads as a whole number what its text says is a decimal.
      const total: ContractColumn = {
         name: "total",
         type: "number",
         numberKind: "integer",
         nativeType: "int",
      };
      const state = (type: string) =>
         judge(
            { ...inputOf(total), schema: { dialect: "databricks" } },
            over({
               name: "total",
               nativeType: type,
               type: "number",
               numberKind: "integer",
            }),
            { ...NOW, dialect: "databricks" },
         ).state;
      expect(state("int")).toBe("bound");
      expect(state("decimal(5,0)")).toBe("broken");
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
            over({ name: "v", type }),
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
