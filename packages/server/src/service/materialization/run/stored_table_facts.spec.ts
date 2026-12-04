// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomUUID } from "node:crypto";
import { mkdirSync, readdirSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import * as path from "node:path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import {
   hardCloseOwnedDuckDBConnections,
   ownDuckDBConnection,
} from "../../duckdb_hard_close";
import { readStoredTableFactsOn, storedTableName } from "./stored_table_facts";

const owner = {};
const dirs: string[] = [];
afterAll(async () => {
   await hardCloseOwnedDuckDBConnections(owner);
   for (const dir of dirs) rmSync(dir, { recursive: true, force: true });
});

/** Every Parquet file under `dir`, recursively. */
function parquetFiles(dir: string): string[] {
   return readdirSync(dir, { recursive: true })
      .map(String)
      .filter((f) => f.endsWith(".parquet"))
      .map((f) => path.join(dir, f));
}

async function lake(): Promise<{ session: DuckDBConnection; data: string }> {
   const dir = path.join(tmpdir(), `stored-facts-${randomUUID()}`);
   dirs.push(dir);
   const data = path.join(dir, "data");
   mkdirSync(data, { recursive: true });
   const session = new DuckDBConnection({
      name: "facts",
      databasePath: ":memory:",
      workingDirectory: ".",
      tempDirectory: path.join(dir, "tmp"),
   });
   ownDuckDBConnection(owner, session);
   await session.runSQL("INSTALL ducklake");
   await session.runSQL("LOAD ducklake");
   await session.runSQL(
      `ATTACH 'ducklake:${path.join(dir, "cat.ducklake")}' AS dest (DATA_PATH '${data}/')`,
   );
   return { session, data };
}

describe("a stored table's facts", () => {
   it("are the live files' count, bytes and row groups, as the files on disk say", async () => {
      const { session, data } = await lake();
      await session.runSQL(
         "CREATE TABLE dest.main.t AS SELECT i, md5(i::VARCHAR) AS s FROM range(300000) r(i)",
      );
      await session.runSQL(
         "INSERT INTO dest.main.t SELECT i, md5(i::VARCHAR) FROM range(300000, 400000) r(i)",
      );
      const files = parquetFiles(data);
      expect(files.length).toBe(2);
      // The oracle: DuckDB's own footer read of the files on disk, and their sizes.
      const footers = await session.runSQL(
         `SELECT sum(num_row_groups) AS n FROM parquet_file_metadata([${files
            .map((f) => `'${f}'`)
            .join(", ")}])`,
      );
      const rowGroups = Number((footers.rows[0] as { n: unknown }).n);
      expect(rowGroups).toBeGreaterThan(2);
      expect(
         await readStoredTableFactsOn(session, "dest", "main", "t"),
      ).toEqual({
         files: 2,
         bytes: files.reduce((sum, f) => sum + statSync(f).size, 0),
         rowGroups,
      });
   });

   it("are zero for a table with no file", async () => {
      const { session } = await lake();
      await session.runSQL("CREATE TABLE dest.main.empty (i INTEGER)");
      expect(
         await readStoredTableFactsOn(session, "dest", "main", "empty"),
      ).toEqual({ files: 0, bytes: 0, rowGroups: 0 });
   });

   it("name a qualified table by its own schema, else the destination's", () => {
      expect(storedTableName("analytics.daily", {} as never)).toEqual({
         schema: "analytics",
         table: "daily",
      });
      expect(
         storedTableName("daily", {
            ducklakeConnection: { destinationSchema: "stored" },
         } as never),
      ).toEqual({ schema: "stored", table: "daily" });
      expect(storedTableName("daily", {} as never)).toEqual({
         schema: "main",
         table: "daily",
      });
   });
});
