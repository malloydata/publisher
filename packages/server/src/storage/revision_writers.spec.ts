// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// No writer of the store leaves a row's `revision` empty (#2845). The column
// takes NULL in every table but `syncs`, so the writers hold the rule: an INSERT
// leaves the column to its default of 1, and an UPDATE adds 1 to what is there.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { openSpecCatalog } from "../test_helpers/spec_catalog";
import { textsUnder } from "../test_helpers/sql_texts";
import type { CatalogDriver } from "./catalog_driver";
import type { ResourceRepository } from "./DatabaseInterface";
import { createDuckDBRepository } from "./duckdb/DuckDBRepository";
import { REVISIONED_TABLES } from "./revision";

const TABLES = [...REVISIONED_TABLES, "syncs"];

/** What a text does with `revision` other than the rule; "" when nothing. */
function breaks(text: string): string {
   const insert = /\bINSERT\s+INTO\s+([\w${}…]+)\s*(\(([^)]*)\)|)/gi;
   for (const [, table, list, columns] of text.matchAll(insert)) {
      const isRevisioned = TABLES.includes(table) || table.includes("$");
      if (!isRevisioned) continue;
      if (!list) return `INSERT INTO ${table} without its columns`;
      if (/\brevision\b/i.test(columns)) return `INSERT of revision`;
   }
   for (const [, value] of text.matchAll(
      /(?<!\bcoalesce\()\brevision\s*=\s*([^,\n]+(?:,\s*1\)\s*\+\s*1)?)/gi,
   )) {
      if (!/^(coalesce\(revision, 1\)|syncs\.revision) \+ 1/.test(value)) {
         return `revision = ${value}`;
      }
   }
   return "";
}

describe("the revision of a row", () => {
   it("is left to its default by every INSERT, and raised from what is there by every UPDATE", () => {
      const texts = textsUnder(__dirname).filter(
         // Those that ran before the column was there, and the one that adds it.
         ({ file }) => !file.startsWith("migrations/"),
      );
      expect(
         texts.filter(({ text }) => /\brevision = /.test(text)).length,
      ).toBeGreaterThan(10);
      expect(
         texts
            .map(({ file, line, text }) => ({
               at: `${file}:${line}`,
               why: breaks(text),
            }))
            .filter(({ why }) => why),
      ).toEqual([]);
   });

   it("is seen by that check where a statement empties it", () => {
      for (const sql of [
         "INSERT INTO packages (id, revision) VALUES (?, NULL)",
         "INSERT INTO versions VALUES (?, ?)",
         "UPDATE packages SET revision = ? WHERE id = ?",
         "UPDATE packages SET revision = revision + 1",
         "UPDATE packages SET name = ?, revision = NULL",
      ]) {
         expect(breaks(sql)).not.toBe("");
      }
      for (const sql of [
         "UPDATE packages SET revision = coalesce(revision, 1) + 1, name = ?",
         "UPDATE x SET y = ? WHERE coalesce(revision, 1) = ?",
         "INSERT INTO secrets VALUES (?)",
      ]) {
         expect(breaks(sql)).toBe("");
      }
   });
});

describe("in the store", () => {
   let db: CatalogDriver;
   let close: () => Promise<void>;
   let repo: ResourceRepository;

   beforeEach(async () => {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      ({ db, close } = await openSpecCatalog());
      repo = createDuckDBRepository(db);
   });
   afterEach(() => close());

   const revisions = async (): Promise<Record<string, (number | null)[]>> =>
      Object.fromEntries(
         await Promise.all(
            TABLES.map(async (table) => [
               table,
               (
                  await db.all<{ revision: number | bigint | null }>(
                     `SELECT revision FROM ${table}`,
                  )
               ).map(({ revision }) =>
                  revision === null ? null : Number(revision),
               ),
            ]),
         ),
      );

   it("every table with a revision is one that is checked", async () => {
      const rows = await db.all<{ name: string }>(
         `SELECT table_name AS name FROM information_schema.columns
           WHERE table_catalog = current_database() AND table_schema = current_schema()
              AND column_name = 'revision'`,
      );
      expect(rows.map(({ name }) => name).sort()).toEqual([...TABLES].sort());
   });

   it("a new row of each table is at 1, and one that an older release left empty is at 2 after an update", async () => {
      const env = await repo.createEnvironment({ name: "e", path: "/e" });
      const pkg = await repo.createPackage({
         environmentId: env.id,
         name: "p",
      });
      const connection = await repo.createConnection({
         environmentId: env.id,
         name: "c",
         type: "postgres",
         config: { host: "a" },
      });
      const destination = (host: string) =>
         repo.upsertStorageDestination({
            environmentId: env.id,
            name: "s",
            type: "ducklake",
            config: { host },
         });
      await destination("a");
      await repo.commitPublish(
         {
            versionId: "1.0.0",
            environmentId: env.id,
            packageName: "p",
            dirName: "1.0.0",
            contentHash: "h",
            sourceLocation: "/p",
            manifestPath: null,
            description: null,
         },
         () => false,
      );
      const run = await repo.createMaterialization(env.id, "p", "PENDING");
      const made = await revisions();
      expect(Object.values(made).flat()).not.toContain(null);
      for (const table of [
         "environments",
         "connections",
         "storage_destinations",
         "versions",
         "materializations",
      ]) {
         expect(made[table]).toEqual([1]);
      }
      // The store's own mark (store_mark.ts).
      expect(made.syncs).toEqual([1]);

      for (const table of REVISIONED_TABLES) {
         await db.run(`UPDATE ${table} SET revision = NULL`);
      }
      await repo.updateEnvironment(env.id, { description: "d" });
      await repo.updatePackage(pkg.id, { description: "d" });
      await repo.updateConnection(connection.id, { config: { host: "b" } });
      await destination("b");
      await repo.setVersionManifestPath(env.id, "p", "1.0.0", "gs://b/m.json");
      await repo.updateMaterialization(run.id, { error: "x" });
      const updated = await revisions();
      for (const table of REVISIONED_TABLES) {
         expect([table, updated[table]]).toEqual([table, [2]]);
      }
   });
});
