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
import { deleteEngineRows, ENGINE_TABLES } from "./catalog_store";
import { deleteEnvironmentEmbeddings, deletePackageEmbeddings } from "./purge";

let dir: string;
let db: DuckDBConnection;
beforeEach(async () => {
   dir = await fs.mkdtemp(path.join(os.tmpdir(), "retrieval-tx-"));
   db = new DuckDBConnection(path.join(dir, "test.db"));
   await db.initialize();
   await initializeSchema(db);
});
afterEach(async () => {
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

const PURGED = [...ENGINE_TABLES, "source_summaries"];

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
   for (const table of PURGED) {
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

describe("deleteEngineRows", () => {
   it("a failure at any table's delete removes none of the package's rows", async () => {
      await seedEveryTable("env", "pkg");
      const before = await counts(ENGINE_TABLES);
      expect(before).toEqual(ENGINE_TABLES.map(() => 1));

      for (let nth = 1; nth <= ENGINE_TABLES.length; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(deleteEngineRows(db, "env", "pkg")).rejects.toThrow(
            `injected failure at write ${nth}`,
         );
         failing.restore();
         expect(await counts(ENGINE_TABLES)).toEqual(before);
      }

      await deleteEngineRows(db, "env", "pkg");
      expect(await counts(ENGINE_TABLES)).toEqual(ENGINE_TABLES.map(() => 0));
   });
});

describe("the purge a delete owes", () => {
   it("a package purge that fails part-way removes none of its rows, the warehouse values included", async () => {
      await seedEveryTable("env", "pkg");
      await seedEveryTable("env", "other");
      const before = await counts(PURGED);
      for (let nth = 1; nth <= PURGED.length; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(
            deletePackageEmbeddings(db, "env", "pkg"),
         ).rejects.toThrow(`injected failure at write ${nth}`);
         failing.restore();
         expect(await counts(PURGED)).toEqual(before);
      }
      await deletePackageEmbeddings(db, "env", "pkg");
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
      const before = await counts(PURGED);
      for (let nth = 1; nth <= PURGED.length; nth++) {
         const failing = failNthWrite(db, nth);
         await expect(deleteEnvironmentEmbeddings(db, "env")).rejects.toThrow(
            `injected failure at write ${nth}`,
         );
         failing.restore();
         expect(await counts(PURGED)).toEqual(before);
      }
   });
});

describe("the retired copies a 0.28.x rollback writes", () => {
   it("a package delete clears them while they exist, and skips them once dropped", async () => {
      await db.run(
         `INSERT INTO dimension_values (environment_name, package_name, dimension_key, value, normalized, count, origin, updated_at)
          VALUES ('env', 'pkg', 'k', 'a warehouse value', 'a warehouse value', 1, 'data', now())`,
      );
      await deletePackageEmbeddings(db, "env", "pkg");
      expect(await counts(["dimension_values"])).toEqual([0]);
      for (const table of [
         "catalog_nodes",
         "catalog_edges",
         "dimension_values",
      ]) {
         await db.run(`DROP TABLE ${table}`);
      }
      await deletePackageEmbeddings(db, "env", "pkg");
   });
});
