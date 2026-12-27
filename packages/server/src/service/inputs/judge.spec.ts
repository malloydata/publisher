// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { ContractColumn, InputContract } from "./contract";
import {
   type ConnectionNow,
   judge as judgeBy,
   neededColumns,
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

   it("lets a column be added, renamed by case alone, or spelled otherwise, which it tells", () => {
      expect(
         judge(
            inputOf(ID, DAY),
            seen({ ID: "INTEGER", day: "DATE", x: "BLOB" }),
            NOW,
         ),
      ).toEqual(BOUND);
      expect(
         judge(inputOf(ID, DAY), seen({ id: "int", day: "DATE" }), NOW),
      ).toEqual({ ...BOUND, remapped: ["id"] });
   });

   it("tells another spelling from the catalog alone, and beside a column that is refused", () => {
      const on = { ...NOW, dialect: "postgres" };
      const input = (...columns: ContractColumn[]) => ({
         ...inputOf(...columns),
         schema: { dialect: "postgres" },
      });
      const id = { ...ID, nativeType: "integer" };
      expect(judge(input(id), seen({ id: "int4" }), on)).toEqual({
         ...BOUND,
         remapped: ["id"],
      });
      expect(
         judge(input(id, DAY), seen({ id: "int4", day: "text" }), on),
      ).toMatchObject({
         finding: { columns: [{ name: "day" }] },
         beside: { remapped: ["id"] },
      });
   });

   it("tells a declared number over a type that a number reads less exactly", () => {
      const declared = (name: string): ContractColumn => ({
         name,
         type: "number",
      });
      const input: InputContract = {
         ...inputOf(declared("big"), declared("wide"), declared("small")),
         origin: "declared",
      };
      const now = seen({
         big: "BIGINT",
         wide: "DECIMAL(38,2)",
         small: "INTEGER",
      });
      expect(judge(input, now, NOW)).toEqual({
         ...BOUND,
         imprecise: ["big", "wide"],
      });
      const { big, wide } = {
         big: { ...ID, name: "big", nativeType: "BIGINT" },
         wide: { ...ID, name: "wide", nativeType: "DECIMAL(38,2)" },
      };
      big.numberKind = "bigint";
      expect(judge(inputOf(big), now, NOW)).not.toHaveProperty("imprecise");
      expect(judge(inputOf(wide), now, NOW)).not.toHaveProperty("imprecise");
   });

   it("names each column that is gone or has another type", () => {
      expect(
         judge(
            inputOf(ID, DAY),
            over(
               { name: "id2", type: "number" },
               { name: "day", nativeType: "TIMESTAMP" },
            ),
            NOW,
         ),
      ).toEqual({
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

   describe("of an input with several columns of one name", () => {
      const sqlOn = (dialect: string, ...columns: ContractColumn[]) => ({
         ...inputOf(...columns),
         handle: "sql:s",
         kind: "sql" as const,
         schema: {
            dialect,
            fields: columns.map(({ name, type }) => ({ name, type })),
         },
      });
      const col = (name: string) => ({
         name,
         type: "number",
         numberKind: "integer" as const,
         nativeType: "integer",
      });
      const stateOn = (
         dialect: string,
         had: ContractColumn[],
         now: ObservedColumn[],
      ) => judge(sqlOn(dialect, ...had), over(...now), { ...NOW, dialect });
      const ID_GONE = (...names: string[]): ReturnType<typeof judge> => ({
         state: "broken",
         finding: {
            kind: "columns",
            columns: names.map((name) => ({
               name,
               expected: "integer",
               shared: true,
            })),
         },
      });

      it("binds it while all are there, and is broken, told once, when one is gone", () => {
         const [k, id] = [col("k"), col("id")];
         expect(stateOn("postgres", [k, id, id], [k, id, id])).toEqual(BOUND);
         expect(stateOn("postgres", [k, id, id], [k, id])).toEqual(
            ID_GONE("id"),
         );
         expect(stateOn("postgres", [id, id, id], [id, id])).toEqual(
            ID_GONE("id"),
         );
         expect(stateOn("postgres", [id, id], [k])).toEqual({
            ...ID_GONE("id"),
            beside: { added: ["k"] },
         } as ReturnType<typeof judge>);
         expect(stateOn("postgres", [k, id], [k, id, id])).toEqual(BOUND);
      });

      it("goes by their number and not their types, by which no contract tells them apart", () => {
         const [id, day] = [
            col("id"),
            { name: "id", type: "date", nativeType: "date" },
         ];
         expect(stateOn("postgres", [id, day], [day, id])).toEqual(BOUND);
         const { nativeType: _, ...bareId } = id;
         const { nativeType: __, ...bareDay } = day;
         const inWords = [bareId, bareDay];
         const input = sqlOn("postgres", bareId, bareDay);
         const now = { ...NOW, dialect: "postgres" };
         for (const publisher of ["0.30.0", "0.31.0"]) {
            expect(
               judgeBy(input, over(...inWords), now, { publisher }),
            ).toEqual(BOUND);
            expect(
               judgeBy(input, over(inWords[0]), now, { publisher }).state,
            ).toBe("broken");
         }
      });

      it("takes names that differ by case for one where the database does", () => {
         const [id, ID] = [col("id"), col("ID")];
         expect(stateOn("postgres", [id, ID], [id, ID])).toEqual(BOUND);
         expect(stateOn("postgres", [id, id], [id, ID])).toEqual({
            ...ID_GONE("id"),
            beside: { added: ["ID"] },
         } as ReturnType<typeof judge>);
         expect(stateOn("trino", [id, ID], [id, ID])).toEqual(BOUND);
         expect(stateOn("trino", [id, ID], [id])).toEqual(ID_GONE("id", "ID"));
      });

      it("counts what the catalog alone said since, and none where nothing was read", () => {
         const id = col("id");
         const input = sqlOn("postgres", id, id);
         const now = { ...NOW, dialect: "postgres" };
         const listed = [{ name: "id", nativeType: "integer" }];
         expect(judge(input, { ...over(id, id), later: listed }, now)).toEqual(
            ID_GONE("id"),
         );
         expect(judge(input, undefined, now)).toEqual(WAITING);
         expect(judge(input, { ...over(), malloy: null }, now)).toEqual({
            state: "broken",
            finding: { kind: "gone" },
         });
      });
   });

   it("refuses a contract with the database's type for a column no longer listed", () => {
      const pg = { ...NOW, dialect: "postgres" } as ConnectionNow;
      const on = (...columns: ContractColumn[]) => ({
         ...inputOf(...columns),
         schema: { dialect: "postgres" },
      });
      const whole = { type: "number", numberKind: "integer" } as const;
      const id = { name: "id", nativeType: "integer", ...whole };
      const day = { name: "day", type: "date" };
      const typed = { ...day, nativeType: "date" };
      const refused = (unlisted?: true) => ({
         state: "broken",
         finding: {
            kind: "columns",
            columns: [
               { name: "day", expected: "date", ...(unlisted && { unlisted }) },
            ],
         },
      });
      const input = on(id, typed);
      expect(judge(input, over(id, day), pg)).toEqual(refused(true) as never);
      // Also where Malloy was not asked.
      expect(judge(input, seen({ id: "integer" }), pg)).toEqual(
         refused(true) as never,
      );
      // Where Malloy lacks it too, it was dropped.
      expect(judge(input, over(id), pg)).toEqual(refused() as never);
      expect(judge(on(id), over(id, day), pg)).toEqual(BOUND);
      // Captured while the catalog hid it, or of a text, which has none.
      expect(judge(on(id, day), over(id, day), pg)).toEqual(BOUND);
      const text = { ...input, kind: "sql" } as const;
      expect(judge(text, over(id, day), pg)).toEqual(BOUND);
      // Nor is a column of the database's own that no catalog lists missed.
      const added = {
         ...inputOf({
            name: "_PARTITIONTIME",
            type: "timestamp",
            nativeType: "TIMESTAMP",
         }),
         schema: { dialect: "standardsql" },
      };
      const bigquery = { ...NOW, dialect: "standardsql" } as ConnectionNow;
      expect(
         judge(
            added,
            over({ name: "_PARTITIONTIME", type: "timestamp" }),
            bigquery,
         ),
      ).toEqual(BOUND);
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
         expect(judge(input, passed, { ...NOW, ...changed })).toEqual({
            ...WAITING,
            readBefore: true,
         });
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

   it("compares Malloy's words where the database lists no type of its own", () => {
      const on = { ...NOW, dialect: "postgres" };
      const id = (numberKind: "integer" | "bigint" | "float") =>
         over({ name: "id", type: "number", numberKind });
      for (const nativeType of ["integer", undefined]) {
         const input = {
            ...inputOf({ ...ID, nativeType }),
            schema: { dialect: "postgres" },
         };
         expect(judge(input, id("integer"), on)).toEqual(BOUND);
         expect(judge(input, id("bigint"), on)).toEqual({
            ...BOUND,
            widened: ["id"],
         });
         expect(judge(input, id("float"), on)).toMatchObject({
            finding: { columns: [{ name: "id", found: "float" }] },
         });
      }
      // Of another login, it counts for nothing.
      expect(
         judge(inputOf(ID), id("integer"), { ...NOW, identity: "b" }),
      ).toEqual({ ...WAITING, readBefore: true });
   });

   it("waits for a column that the last check did not look for", () => {
      const input = inputOf(ID, { name: "hidden", type: "string" });
      const id = { name: "id", nativeType: "INTEGER" };
      const by = (...columns: ObservedColumn[]) =>
         judge(input, over(...columns), NOW);
      expect(by(id)).toEqual({ state: "waiting", notLookedFor: true });
      expect(by(id, { name: "hidden", type: "string" })).toEqual(BOUND);
      expect(by({ ...id, type: "number" })).toEqual({
         state: "broken",
         finding: {
            kind: "columns",
            columns: [{ name: "hidden", expected: "string" }],
         },
      });
      // Once its right is given, by the catalog alone.
      expect(by(id, { name: "hidden", nativeType: "VARCHAR" })).toEqual(BOUND);
      expect(by(id, { name: "hidden", nativeType: "DATE" })).toMatchObject({
         finding: { columns: [{ found: "DATE" }] },
      });
   });

   it("compares the members of a list or a record that the catalog does not spell", () => {
      const fields = (type: string) => [
         { name: "city", type },
         { name: "zip", type: "string" },
      ];
      const address = (type: string) => ({
         name: "address",
         type: "record",
         fields: fields(type),
      });
      const input: InputContract = {
         ...inputOf({ name: "address", type: "record", nativeType: "STRUCT" }),
         schema: { dialect: "databricks", fields: [address("string")] },
      };
      const on = { ...NOW, dialect: "databricks" };
      const by = (type: string) =>
         judge(input, over({ ...address(type), nativeType: "STRUCT" }), on);
      expect(by("string")).toEqual(BOUND);
      expect(by("date")).toMatchObject({
         finding: { columns: [{ name: "address", found: "another record" }] },
      });
      expect(
         judge(input, over({ name: "address", nativeType: "STRUCT" }), on),
      ).toEqual({ state: "waiting", notLookedFor: true });
   });

   it("needs Malloy's read where the same type in the catalog does not say all", () => {
      const needed = (
         dialect: string,
         column: ContractColumn,
         more: Partial<InputContract> = {},
         publisher = "0.31.0",
      ) =>
         neededColumns(
            { ...inputOf(column), schema: { dialect }, ...more },
            { publisher },
         )[0].nativeType === undefined;
      const list = (nativeType: string): ContractColumn => ({
         name: "l",
         type: "array",
         nativeType,
      });
      expect(needed("postgres", ID)).toBe(false);
      expect(needed("snowflake", ID)).toBe(false);
      expect(needed("postgres", list("integer[]"))).toBe(false);
      expect(needed("postgres", list("address[]"))).toBe(true);
      expect(needed("snowflake", list("ARRAY"))).toBe(false);
      expect(needed("databricks", ID)).toBe(true);
      expect(needed("postgres", ID, { origin: "declared" })).toBe(true);
      expect(needed("postgres", ID, {}, "0.30.4")).toBe(true);
   });

   it("takes no other sample of a Snowflake VARIANT, OBJECT or ARRAY for a change", () => {
      const now = { ...NOW, dialect: "snowflake" };
      const member = (name: string, type: string) => ({ name, type });
      const readings: Omit<ObservedColumn, "name" | "nativeType">[] = [
         { type: "record", fields: [member("a", "number")] },
         { type: "record", fields: [member("a", "string")] },
         {
            type: "record",
            fields: [member("a", "number"), member("b", "date")],
         },
         { type: "sql native", rawType: "variant" },
         { type: "string" },
      ] as never;
      for (const nativeType of ["VARIANT", "OBJECT", "ARRAY"]) {
         const v = { name: "v", type: "record", nativeType };
         const input = {
            ...inputOf(v),
            schema: {
               dialect: "snowflake",
               fields: [{ ...readings[0], name: "v" }],
            },
         };
         for (const publisher of ["0.30.0", "0.31.0"]) {
            const stateOver = (...columns: ObservedColumn[]) =>
               judgeBy(input, over(...columns), now, { publisher }).state;
            for (const reading of readings) {
               expect(
                  stateOver({ ...reading, name: "v", nativeType } as never),
               ).toBe("bound");
            }
            expect(
               stateOver({ name: "v", type: "string", nativeType: "VARCHAR" }),
            ).toBe("broken");
         }
         // So the catalog tells it, and nothing is sampled.
         expect(judge(input, seen({ v: nativeType }), now).state).toBe("bound");
      }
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
});
