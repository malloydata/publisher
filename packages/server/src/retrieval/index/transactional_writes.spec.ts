// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Retrieval's multi-statement writes against a real database: a statement that
 * fails part-way leaves the rows as they were. Each case fails every write in
 * turn (failNthWrite), so a statement added later is covered too.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { initializeSchema } from "../../storage/duckdb/schema";
import { failNthWrite } from "../../test_helpers/write_failure";
import { catalogOf } from "../../test_helpers/derived_store_fixture";
import { DerivedStore, jsonPayload } from "../../storage/derived_store";
import { ENGINE_TABLES } from "./catalog_store";
import { deleteEnvironmentRows, deletePackageRows } from "./purge";

let dir: string;
let db: DuckDBConnection;
let derived: DerivedStore;
beforeEach(async () => {
   dir = await fs.mkdtemp(path.join(os.tmpdir(), "retrieval-tx-"));
   db = new DuckDBConnection(path.join(dir, "test.db"));
   await db.initialize();
   await initializeSchema(db);
   derived = await DerivedStore.open(db);
});
afterEach(async () => {
   await derived.close();
   await db.close();
   await fs.rm(dir, { recursive: true, force: true });
});

async function counts(tables: readonly string[]): Promise<number[]> {
   const out: number[] = [];
   for (const table of tables) {
      const [row] = await db.all<{ n: number }>(
         `SELECT CAST(count(*) AS INTEGER) AS n FROM ${table}`,
      );
      out.push(row.n);
   }
   return out;
}

/** A value of `dataType` for a seeded row. */
function sample(dataType: string): unknown {
   if (dataType.endsWith("[]")) return "[0.5]";
   switch (dataType) {
      case "TIMESTAMP":
      case "TIMESTAMP WITH TIME ZONE":
         return new Date().toISOString();
      case "BOOLEAN":
         return false;
      case "INTEGER":
      case "BIGINT":
      case "DOUBLE":
      case "FLOAT":
         return 1;
      case "JSON":
         return "[]";
      default:
         return "v";
   }
}

/** One row in every table a delete owes, for package `pkg` of `env`. */
async function seedEveryTable(env: string, pkg: string): Promise<void> {
   for (const table of ENGINE_TABLES) {
      const cols = await db.all<{ column_name: string; data_type: string }>(
         `SELECT column_name, data_type FROM duckdb_columns()
          WHERE table_name = ? AND database_name = current_database()
          ORDER BY column_index`,
         [table],
      );
      const params = cols.map((c) =>
         c.column_name === "environment_name"
            ? env
            : c.column_name === "package_name"
              ? pkg
              : sample(c.data_type),
      );
      await db.run(
         `INSERT INTO "${table}" (${cols.map((c) => `"${c.column_name}"`).join(", ")})
          VALUES (${cols.map((c) => (c.data_type.endsWith("[]") ? `?::${c.data_type}` : "?")).join(", ")})`,
         params,
      );
   }
}

describe("the purge a delete owes", () => {
   it("a package purge that fails part-way removes none of its rows, the warehouse values included", async () => {
      await seedEveryTable("env", "pkg");
      await seedEveryTable("env", "other");
      const before = await counts(ENGINE_TABLES);
      for (let nth = 1; nth <= ENGINE_TABLES.length; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(
            deletePackageRows(catalogOf(db, derived), "env", "pkg"),
         ).rejects.toThrow(`injected failure at write ${nth}`);
         failing.restore();
         expect(await counts(ENGINE_TABLES)).toEqual(before);
      }
      await deletePackageRows(catalogOf(db, derived), "env", "pkg");
      const [values] = await db.all<{ n: number }>(
         "SELECT CAST(count(*) AS INTEGER) AS n FROM dimension_value_reads WHERE package_name = 'pkg'",
      );
      expect(values.n).toBe(0);
      // The other package's rows stay.
      const [other] = await db.all<{ n: number }>(
         "SELECT CAST(count(*) AS INTEGER) AS n FROM dimension_value_reads WHERE package_name = 'other'",
      );
      expect(other.n).toBe(1);
   });

   it("an environment purge that fails part-way removes none of its rows", async () => {
      await seedEveryTable("env", "pkg");
      const before = await counts(ENGINE_TABLES);
      for (let nth = 1; nth <= ENGINE_TABLES.length; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(
            deleteEnvironmentRows(catalogOf(db, derived), "env"),
         ).rejects.toThrow(`injected failure at write ${nth}`);
         failing.restore();
         expect(await counts(ENGINE_TABLES)).toEqual(before);
      }
   });

   it("deletes the derived rows first, so a process that stops between the two leaves no stored value", async () => {
      const owner = { environmentName: "env", packageName: "pkg" };
      const other = { environmentName: "env", packageName: "other" };
      const row = [{ key: "k", payload: jsonPayload([["a value", 1]]) }];
      await derived.save(owner, "value_read", row);
      await derived.save(other, "value_read", row);
      await seedEveryTable("env", "pkg");
      const failing = failNthWrite(db, 1);
      await expect(
         deletePackageRows(catalogOf(db, derived), "env", "pkg"),
      ).rejects.toThrow("injected failure");
      failing.restore();
      expect(await derived.rows(owner, "value_read")).toEqual([]);
      expect(await derived.rows(other, "value_read")).toHaveLength(1);
      // The delete tried again finishes.
      await deletePackageRows(catalogOf(db, derived), "env", "pkg");
      expect(await counts(ENGINE_TABLES)).toEqual(ENGINE_TABLES.map(() => 0));
      await deleteEnvironmentRows(catalogOf(db, derived), "env");
      expect(await derived.rows(other, "value_read")).toEqual([]);
   });
});
