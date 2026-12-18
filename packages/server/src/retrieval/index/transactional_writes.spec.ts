// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Retrieval's multi-statement writes against a real database: a statement that
 * fails part-way leaves the rows as they were. Each case fails every write in
 * turn (failNthWrite), so a statement added later is covered too.
 */

import {
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { initializeSchema } from "../../storage/duckdb/schema";
import {
   compilePerSourceFixture,
   PER_SOURCE_PAYMENTS_FILES,
} from "../../test_helpers/per_source_fixture";
import { failNthWrite } from "../../test_helpers/write_failure";
import type { Catalog } from "../model/catalog";
import { deleteEngineRows, ENGINE_TABLES, saveCatalog } from "./catalog_store";
import { deleteEnvironmentEmbeddings, deletePackageEmbeddings } from "./purge";

let catalog: Catalog;
let payments: Catalog;
beforeAll(async () => {
   ({ catalog } = await compilePerSourceFixture());
   ({ catalog: payments } = await compilePerSourceFixture(
      PER_SOURCE_PAYMENTS_FILES,
      {},
   ));
});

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

const textOf = (k: string) => `text of ${k}`;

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

const PURGED = [
   ...ENGINE_TABLES,
   "entity_embeddings",
   "entity_keyphrases",
   "source_summaries",
];

/** One row in every table a delete owes, for package `pkg` of `env`. */
async function seedEveryTable(env: string, pkg: string): Promise<void> {
   await saveCatalog(db, env, pkg, catalog, textOf);
   const now = new Date().toISOString();
   await db.run(
      `INSERT INTO dimension_values (environment_name, package_name, dimension_key, value, normalized, count, origin, updated_at)
       VALUES (?, ?, 'k', 'a warehouse value', 'a warehouse value', 1, 'index', ?)`,
      [env, pkg, now],
   );
}

describe("saveCatalog", () => {
   it("a failure at any write leaves the catalog the package had", async () => {
      await saveCatalog(db, "env", "fixture", catalog, textOf);
      const before = await counts(["catalog_nodes", "catalog_edges"]);
      expect(before[0]).toBeGreaterThan(0);

      // The number of writes one save issues.
      const probe = failNthWrite(db, Number.MAX_SAFE_INTEGER);
      await saveCatalog(db, "env", "fixture", payments, textOf);
      const writes = probe.statements();
      probe.restore();
      expect(writes).toBeGreaterThanOrEqual(4);

      for (let nth = 1; nth <= writes; nth++) {
         await saveCatalog(db, "env", "fixture", catalog, textOf);
         const failing = failNthWrite(db, nth);
         await expect(
            saveCatalog(db, "env", "fixture", payments, textOf),
         ).rejects.toThrow(`injected failure at write ${nth}`);
         failing.restore();
         expect(await counts(["catalog_nodes", "catalog_edges"])).toEqual(
            before,
         );
      }
   });
});

describe("deleteEngineRows", () => {
   it("a failure at any table's delete removes none of the package's rows", async () => {
      await seedEveryTable("env", "pkg");
      const before = await counts(ENGINE_TABLES);
      expect(before.filter((n) => n > 0).length).toBeGreaterThanOrEqual(3);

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
         "SELECT CAST(count(*) AS INTEGER) AS n FROM dimension_values WHERE package_name = 'pkg'",
      );
      expect(values.n).toBe(0);
      // The other package's rows stay.
      const [other] = await db.all<{ n: number }>(
         "SELECT CAST(count(*) AS INTEGER) AS n FROM dimension_values WHERE package_name = 'other'",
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
