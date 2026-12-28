// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Capture } from "./capture";
import { type HeldSchemas, SchemaSource } from "./schema_source";

const HOLDS_NOTHING: HeldSchemas = {
   table: () => undefined,
   sql: () => undefined,
};
const TABLE_QUERY = "run: duckdb.table('t') -> { select: id }";
const SQL_QUERY = 'run: duckdb.sql("SELECT 2 AS two") -> { select: two }';

let connection: DuckDBConnection;
beforeAll(async () => {
   connection = new DuckDBConnection("duckdb", ":memory:");
   await connection.runSQL(
      "CREATE OR REPLACE TABLE t AS SELECT 1 AS id, 'a' AS name",
   );
});
afterAll(() => connection.close());

const holdingNothing = () =>
   new SchemaSource(
      async () => connection,
      () => HOLDS_NOTHING,
      "error",
   );
const queryOn = (source: SchemaSource, malloy: string) =>
   new Runtime({
      urlReader: { readURL: async () => "" },
      connections: source.connections,
   }).loadQuery(malloy);

describe("SchemaSource", () => {
   it("fails a read it does not hold, though the database could answer", async () => {
      for (const malloy of [TABLE_QUERY, SQL_QUERY]) {
         await expect(
            queryOn(holdingNothing(), malloy).getSQL(),
         ).rejects.toThrow("this compile reads no database");
      }
   });

   it("runs no SQL, though Malloy's type says it could", async () => {
      const { source } = new Capture(async () => connection);
      const handed = await source.connections.lookupConnection("duckdb");
      expect(Object.keys(handed).sort()).toEqual([
         "dialectName",
         "fetchSchemaForSQLStruct",
         "fetchSchemaForTables",
         "getDigest",
         "name",
      ]);
      await expect(queryOn(source, TABLE_QUERY).run()).rejects.toThrow(
         "runSQL is not a function",
      );
   });

   it("is not a connection lookup in the types", () => {
      const connections = { lookupConnection: async () => connection };
      // @ts-expect-error a runtime's connections are no SchemaSource
      const source: SchemaSource = { connections };
      expect(source).toBeDefined();
   });
});
