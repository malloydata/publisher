// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, describe, expect, it } from "bun:test";
import { isOfEndedSpec } from "./memory_database_per_spec";

const opened: DuckDBConnection[] = [];

function open(workingDirectory?: string): DuckDBConnection {
   const connection = new DuckDBConnection(
      "duckdb",
      ":memory:",
      workingDirectory,
   );
   opened.push(connection);
   return connection;
}

const keyOf = (connection: DuckDBConnection): string =>
   (connection as unknown as { shareKey: string }).shareKey;

afterEach(async () => {
   for (const connection of opened.splice(0)) await connection.close();
});

describe("an in-memory DuckDB in a spec", () => {
   it("is one database for the connections of one spec file", async () => {
      await open().runSQL("CREATE TABLE t AS SELECT 7 AS v");
      expect((await open().runSQL("SELECT v FROM t")).rows).toEqual([{ v: 7 }]);
   });

   it("is keyed by the spec file, so another file's is another database", () => {
      expect(keyOf(open()).endsWith(`:spec:${Bun.main}`)).toBe(true);
      expect(Bun.main).toBe(import.meta.path);
   });

   it("is closed once another spec file runs", () => {
      const key = keyOf(open());
      expect(isOfEndedSpec(key)).toBe(false);
      expect(isOfEndedSpec(`${key}:scope:1`)).toBe(false);
      expect(isOfEndedSpec(key.replace(Bun.main, "/a.spec.ts"))).toBe(true);
      expect(isOfEndedSpec(keyOf(open(import.meta.dir)))).toBe(false);
   });

   it("keeps the driver's key where it has a directory of its own", () => {
      expect(keyOf(open(import.meta.dir))).not.toContain(":spec:");
   });
});
