// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a locked DuckDB connection refuses of the SQL that a build runs.

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { PersistSource } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import {
   lockDownDuckDBSession,
   networkedDuckDBOptions,
} from "../../duckdb/duckdb_lockdown";
import { DatabaseTier } from "./database_build_strategy";
import type { DatabaseBuildRequest } from "./tier";

/** Calls that are refused, in several spellings. */
const REFUSED_CALLS = [
   "SELECT * FROM histogram('orders', id)",
   "SELECT 1 AS a, (SELECT count(*) FROM main.\"HISTOGRAM\"('orders', id)) AS n",
   "WITH h AS (SELECT * FROM histogram('orders', id)) SELECT * FROM h",
   "SELECT * FROM histogram_values('orders', id)",
   "SELECT * FROM system.main.histogram_values('orders', id)",
   "SELECT * FROM \"Histogram_Values\" -- a comment\n ('orders', id)",
   "SELECT * FROM histogram_values /* a comment */ ('orders', id)",
   "SELECT * FROM duckdb_table_sample('orders')",
];
const REFUSED = /refuses '(histogram|histogram_values|duckdb_table_sample)'/;
const AGGREGATE =
   "SELECT histogram(id)::VARCHAR AS h, max(histogram) AS histogram, 1 AS histogram_values FROM orders";

let dir: string;
let connection: DuckDBConnection;

beforeAll(async () => {
   dir = mkdtempSync(join(tmpdir(), "refused-build-sql-"));
   connection = new DuckDBConnection({
      name: "locked",
      databasePath: join(dir, "db.duckdb"),
      ...networkedDuckDBOptions("attached", "refused-build-sql"),
   });
   await connection.runSQL(
      "CREATE TABLE orders AS SELECT range AS id, 'a' AS histogram FROM range(3)",
   );
   await lockDownDuckDBSession(connection);
});

afterAll(async () => {
   await connection.close();
   rmSync(dir, { recursive: true, force: true });
});

const request = (buildSQL: string, more: object = {}) =>
   ({
      persistSource: {
         name: "built",
         connectionName: "locked",
         dialectName: "duckdb",
      } as unknown as PersistSource,
      instruction: {
         sourceEntityId: "00000000-0000-0000-0000-000000000001",
         physicalTableName: "main.built",
      },
      connection,
      manifest: { update: () => {} },
      buildSQL,
      runOptions: {},
      upstreamReuse: {},
      ...more,
   }) as unknown as DatabaseBuildRequest;

const rows = async (sql: string) => (await connection.runSQL(sql)).rows;

describe("a locked DuckDB connection", () => {
   it("refuses the calls, and runs an aggregate and a column of that name", async () => {
      for (const sql of REFUSED_CALLS) {
         for (const asked of [sql, `DESCRIBE (${sql})`]) {
            await expect(connection.runSQL(asked)).rejects.toThrow(REFUSED);
         }
      }
      expect(await rows(AGGREGATE)).toEqual([
         { h: "{0=1, 1=1, 2=1}", histogram: "a", histogram_values: 1 },
      ]);
   });

   it("builds no table from a refused call, in full or as a delta", async () => {
      for (const sql of REFUSED_CALLS) {
         for (const more of [{}, { incrementalRefresh: {} }]) {
            await expect(
               new DatabaseTier().build(request(sql, more)),
            ).rejects.toThrow(REFUSED);
         }
      }
      expect(
         await rows("SELECT table_name FROM information_schema.tables"),
      ).toEqual([{ table_name: "orders" }]);
   });

   it("builds a table from one that only aggregates", async () => {
      await new DatabaseTier().build(request(AGGREGATE));
      expect(await rows("SELECT * FROM built")).toEqual([
         { h: "{0=1, 1=1, 2=1}", histogram: "a", histogram_values: 1 },
      ]);
   });
});
