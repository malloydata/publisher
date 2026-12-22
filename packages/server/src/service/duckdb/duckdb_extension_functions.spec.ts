// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBInstance } from "@duckdb/node-api";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { isIntrospectionCall } from "./duckdb_introspection";

/**
 * The functions each extension Publisher loads registers that SQL may call,
 * reviewed on DuckDB 2.0.1: every other one must be refused
 * (duckdb_introspection.ts). A name this fails on is new: refuse it if it
 * reaches an attached database, a credential or a remote service past the
 * tables a query reads, else list it here.
 */
const CALLABLE: Record<string, readonly string[]> = {
   httpfs: [],
   azure: [],
   aws: [],
   ducklake: ["murmur3_32"],
   postgres: [
      "postgres_hstore_get",
      "postgres_hstore_to_json",
      "read_postgres_binary",
   ],
};

describe("the functions DuckDB's extensions register", () => {
   let instance: DuckDBInstance;
   beforeAll(async () => {
      instance = await DuckDBInstance.create(":memory:", { threads: "1" });
   });
   afterAll(() => instance.closeSync());

   it.each(Object.entries(CALLABLE))(
      "%s: each is refused, or reviewed as callable",
      async (extension, callable) => {
         const connection = await instance.connect();
         try {
            const names = async () =>
               (
                  await (
                     await connection.run(
                        "SELECT DISTINCT function_name FROM duckdb_functions()",
                     )
                  ).getRows()
               ).map((row) => String(row[0]).toLowerCase());
            const before = new Set(await names());
            await connection.run(`INSTALL ${extension}`);
            await connection.run(`LOAD ${extension}`);
            const open = (await names()).filter(
               (name) => !before.has(name) && !isIntrospectionCall(name),
            );
            expect(open.sort()).toEqual([...callable].sort());
         } finally {
            connection.closeSync();
         }
      },
      60_000,
   );
});
