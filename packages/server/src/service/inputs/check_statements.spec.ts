// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import type { Connection } from "@malloydata/malloy";
import { toldNativeTypes } from "./check_statements";

type Told = Parameters<NonNullable<Parameters<typeof toldNativeTypes>[3]>>[0];

/** A connection that answers each statement with `answer`, as its own method. */
function connected(answer: () => unknown) {
   const connection = {
      name: "wh",
      dialectName: "postgres",
      answer,
      async runSQL() {
         return this.answer();
      },
   };
   return connection as unknown as Connection;
}
function telling(
   connection: Connection,
   describe: Parameters<typeof toldNativeTypes>[2],
) {
   const told: Told[] = [];
   const types = toldNativeTypes(
      "e1",
      async () => connection,
      describe,
      (statement) => told.push(statement),
   );
   return { types, told };
}
const described = async () => ({ columns: [] });
const at = expect.any(Number) as unknown as number;
const LINE = { environmentId: "e1", connectionName: "wh", durationMs: at };

it("tells one statement for the many tables it reads, with its cost and no name", async () => {
   const { types, told } = telling(
      connected(() => ({
         rows: [],
         totalRows: 0,
         runStats: { queryCostBytes: 7 },
      })),
      described,
   );
   await types.tables(
      ["public.orders", "public.items"].map((table) => ({
         connectionName: "wh",
         table,
      })),
   );
   expect(told).toEqual([
      { ...LINE, kind: "catalog", failed: false, queryCostBytes: 7 },
   ]);
   expect(JSON.stringify(told)).not.toMatch(/orders|items|SELECT/i);
});

it("tells a statement that failed", async () => {
   const { types, told } = telling(
      connected(() => {
         throw new Error("no such column");
      }),
      described,
   );
   await types.tables([{ connectionName: "wh", table: "public.orders" }]);
   expect(told).toEqual([{ ...LINE, kind: "catalog", failed: true }]);
});

it("tells a describe once, on the connection's own, and none that was not sent", async () => {
   const connection = connected(() => ({ rows: [], totalRows: 0 }));
   const given: Connection[] = [];
   const answers = [
      { columns: [] },
      { failed: "syntax error" },
      { unsupported: true as const },
   ];
   const { types, told } = telling(connection, async (open) => {
      given.push(open);
      await open.runSQL("DESCRIBE");
      return answers.shift()!;
   });
   for (let i = 0; i < 3; i++) await types.output("wh", "SELECT 1");
   expect(told).toEqual([
      { ...LINE, kind: "describe", failed: false },
      { ...LINE, kind: "describe", failed: true },
   ]);
   expect(given.every((open) => open === connection)).toBe(true);
});

it("tells Malloy's own read of a table's schema, whether its connection has a fresh read or not", async () => {
   const own = Object.assign(
      connected(() => undefined),
      {
         uncachedSchemaRead: async () => ({
            schemas: { table: { fields: [] } },
            errors: {},
         }),
         uncachedSqlRead: async () => ({ structDef: { fields: [] } }),
      },
   );
   class Base {
      dialectName = "postgres";
      checkSchemaCache() {}
      fetchSchemaForTables() {}
      fetchSchemaForSQLStruct() {}
   }
   class Malloys extends Base {
      async fetchTableSchema() {
         return "permission denied";
      }
      async fetchSelectSchema() {
         return "permission denied";
      }
   }
   for (const [connection, failed] of [
      [own, false],
      [new Malloys() as unknown as Connection, true],
   ] as const) {
      const { types, told } = telling(connection, described);
      for (const kind of ["table", "sql"] as const) {
         const input = { connectionName: "wh", kind, asked: "public.orders" };
         const reading = await types.schema(input);
         expect("columns" in reading).toBe(!failed);
      }
      const line = { ...LINE, kind: "schema", failed } as const;
      expect(told).toEqual([line, line]);
   }
});

it("gives up on a describe or an open that never answers, and keeps the others", async () => {
   const never = new Promise<never>(() => {});
   const told: Told[] = [];
   const types = toldNativeTypes(
      "e1",
      (name) =>
         name === "stuck" ? never : Promise.resolve(connected(() => never)),
      (_, sql) => (sql === "hangs" ? never : Promise.resolve({ columns: [] })),
      (statement) => told.push(statement),
      10,
   );
   expect(
      await Promise.all([
         types.output("wh", "hangs"),
         types.output("wh", "SELECT 1"),
         types.output("stuck", "SELECT 1"),
      ]),
   ).toEqual([
      { failed: "no answer within 0.01 seconds" },
      { columns: [], dialect: "postgres" },
      { failed: "no answer within 0.01 seconds", unopened: true },
   ]);
   expect(told.map((one) => one.failed).sort()).toEqual([false, true]);
});
