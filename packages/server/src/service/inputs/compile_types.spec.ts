// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { VersionContract } from "./contract";
import { heldByContract } from "./contract_config";
import {
   type CapturedRead,
   type HeldSchemas,
   type OnMiss,
   SchemaSource,
} from "./schema_source";

const HOLDS_NOTHING: HeldSchemas = {
   table: () => undefined,
   sql: () => undefined,
};
const TABLE_QUERY = "run: duckdb.table('t') -> { select: id }";
const SQL_QUERY = 'run: duckdb.sql("SELECT 2 AS two") -> { select: two }';

let connection: DuckDBConnection;
beforeAll(async () => {
   connection = new DuckDBConnection("duckdb", ":memory:");
   await connection.runSQL("CREATE TABLE t AS SELECT 1 AS id, 'a' AS name");
});
afterAll(() => connection.close());

const sourceOver = (onMiss: OnMiss, held = HOLDS_NOTHING) =>
   new SchemaSource(
      async () => connection,
      () => held,
      onMiss,
   );
const queryOn = (source: SchemaSource, malloy: string) =>
   new Runtime({
      urlReader: { readURL: async () => "" },
      connections: source.connections,
   }).loadQuery(malloy);

describe("SchemaSource", () => {
   it("captures what it reads, and answers from what is held after", async () => {
      const reads: CapturedRead[] = [];
      const capture = sourceOver({ capture: (read) => reads.push(read) });
      const sql = await queryOn(capture, TABLE_QUERY).getSQL();
      await queryOn(capture, SQL_QUERY).getSQL();
      expect(reads.map((r) => [r.connectionName, r.kind, !!r.schema])).toEqual([
         ["duckdb", "table", true],
         ["duckdb", "sql", true],
      ]);
      const [table] = reads;
      if (table.kind !== "table" || !table.schema) throw new Error("no table");
      const contract = {
         inputs: [
            {
               kind: "table",
               connectionName: "duckdb",
               handle: table.path,
               schema: table.schema,
            },
         ],
      } as unknown as VersionContract;
      const held = heldByContract(contract)(connection);
      expect(
         await queryOn(sourceOver("error", held), TABLE_QUERY).getSQL(),
      ).toBe(sql);
   });

   it("captures a read that failed", async () => {
      const reads: CapturedRead[] = [];
      const capture = sourceOver({ capture: (read) => reads.push(read) });
      await expect(
         queryOn(
            capture,
            "run: duckdb.table('gone') -> { select: * }",
         ).getSQL(),
      ).rejects.toThrow();
      expect(reads).toHaveLength(1);
      expect(reads[0]).toMatchObject({ kind: "table", path: "gone" });
      expect(reads[0].error).toContain("gone");
   });

   it("fails a read it does not hold, though the database could answer", async () => {
      for (const malloy of [TABLE_QUERY, SQL_QUERY]) {
         await expect(
            queryOn(sourceOver("error"), malloy).getSQL(),
         ).rejects.toThrow("this compile reads no database");
      }
   });

   it("runs no SQL, though Malloy's type says it could", async () => {
      const source = sourceOver({ capture: () => {} });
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
