// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The database tier's drop: the table, then the staging and backup names a
 * crashed build can leave. The leftovers are dropped even when the table's
 * own drop fails, as when a view an earlier release left holds its name, and
 * the failure is thrown after them.
 */

import { afterEach, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { backupSuffix, stagingSuffix } from "./build_table_names";
import { DatabaseTier } from "./database_build_strategy";
import type { DatabaseSite } from "./tier";

const SOURCE = "0123456789abcdef0123456789abcdef";
const connections: DuckDBConnection[] = [];

afterEach(async () => {
   for (const c of connections.splice(0)) await c.close();
});

async function tables(c: DuckDBConnection): Promise<string[]> {
   const result = await c.runSQL(
      "SELECT table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE' ORDER BY 1",
   );
   return result.rows.map((r) => String(r.table_name));
}

describe("the database tier's drop", () => {
   it("drops the table and both leftover names", async () => {
      const c = new DuckDBConnection("drop_ok", ":memory:");
      connections.push(c);
      for (const name of [
         "t",
         `t${stagingSuffix(SOURCE)}`,
         `t${backupSuffix(SOURCE)}`,
      ]) {
         await c.runSQL(`CREATE TABLE "${name}" AS SELECT 1 AS x`);
      }
      await new DatabaseTier().drop(
         { connection: c } as unknown as DatabaseSite,
         { physicalTableName: "t", leftoversOf: SOURCE },
      );
      expect(await tables(c)).toEqual([]);
   });

   it("still drops the leftovers when a view holds the table's name, then throws", async () => {
      const c = new DuckDBConnection("drop_view", ":memory:");
      connections.push(c);
      await c.runSQL(`CREATE VIEW "t" AS SELECT 1 AS x`);
      for (const name of [
         `t${stagingSuffix(SOURCE)}`,
         `t${backupSuffix(SOURCE)}`,
      ]) {
         await c.runSQL(`CREATE TABLE "${name}" AS SELECT 1 AS x`);
      }
      const err = await new DatabaseTier()
         .drop({ connection: c } as unknown as DatabaseSite, {
            physicalTableName: "t",
            leftoversOf: SOURCE,
         })
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(err).toBeInstanceOf(Error);
      expect(await tables(c)).toEqual([]);
   });
});
