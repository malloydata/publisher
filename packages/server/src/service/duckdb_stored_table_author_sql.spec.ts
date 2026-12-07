// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Author SQL on a managed connection that names a table Publisher stores
 * for another package's model fails the load (managed_stored_tables.ts): a
 * `.table()` or `.sql()` source reads its rows only through that model. The
 * check runs after the managed scope's, and only on a managed connection.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { authorSqlRefusals } from "./duckdb_lockdown";

let connection: DuckDBConnection;
let runtime: Runtime;

beforeAll(async () => {
   connection = new DuckDBConnection("credible", ":memory:");
   await connection.runSQL("CREATE TABLE theirs AS SELECT 1 AS id");
   await connection.runSQL("CREATE TABLE orders AS SELECT 1 AS id");
   await connection.runSQL("CREATE SCHEMA other_schema");
   await connection.runSQL(
      "CREATE TABLE other_schema.theirs AS SELECT 1 AS id",
   );
   runtime = new Runtime({
      urlReader: { readURL: async () => "" },
      connections: new FixedConnectionMap(
         new Map([["credible", connection]]),
         "credible",
      ),
   });
});

afterAll(async () => {
   await connection?.close();
});

async function refusalsOf(
   text: string,
   managed: boolean,
): Promise<{ refusals: string[]; asked: string[] }> {
   const modelDef = (await runtime.loadModel(text).getModel())._modelDef;
   const asked: string[] = [];
   const refusals = await authorSqlRefusals("m.malloy", modelDef, {
      managedSchemas: async () => (managed ? new Set(["main"]) : undefined),
      storedTableRefusal: async (name, what, sql) => {
         asked.push(sql);
         return /theirs/.test(sql) ? `${what} on '${name}' stored` : undefined;
      },
   });
   return { refusals, asked };
}

describe("author SQL naming a stored table on a managed connection", () => {
   it("refuses a .table() and a .sql() source that name one", async () => {
      const { refusals } = await refusalsOf(
         `source: a is credible.table('main.theirs')
source: b is credible.sql("SELECT * FROM theirs")
source: c is credible.table('orders')`,
         true,
      );
      expect(refusals.sort()).toEqual([
         "m.malloy: A .sql() source on 'credible' stored",
         "m.malloy: A .table() source on 'credible' stored",
      ]);
   });

   it("asks nothing of a connection that is not managed", async () => {
      const { refusals, asked } = await refusalsOf(
         "source: a is credible.table('main.theirs')",
         false,
      );
      expect({ refusals, asked }).toEqual({ refusals: [], asked: [] });
   });

   it("asks nothing of SQL the managed scope already refused", async () => {
      const { refusals, asked } = await refusalsOf(
         'source: a is credible.sql("SELECT * FROM other_schema.theirs")',
         true,
      );
      expect(asked).toEqual([]);
      expect(refusals).toHaveLength(1);
      expect(refusals[0]).toContain("reads only its own catalog's tables");
   });
});
