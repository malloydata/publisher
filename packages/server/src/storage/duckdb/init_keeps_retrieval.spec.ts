// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { ENGINE_TABLES } from "../../retrieval/index/catalog_store";
import { DuckDBConnection } from "./DuckDBConnection";
import {
   deleteUnnamedRetrievalRows,
   initializeSchema,
   RETRIEVAL_CACHE_TABLES,
} from "./schema";

const TEST_DB_DIR = path.join(os.tmpdir(), "duckdb-init-keeps-retrieval");

async function seedQuestions(
   db: DuckDBConnection,
   environment: string,
   pkg: string,
): Promise<void> {
   await db.run(
      `INSERT INTO node_questions VALUES (?, ?, 's.d', 'i', 'h', 'm', '[]', now())`,
      [environment, pkg],
   );
}

async function readPackages(db: DuckDBConnection): Promise<string[]> {
   const rows = await db.all<{ p: string }>(
      `SELECT environment_name || '/' || package_name AS p FROM node_questions ORDER BY p`,
   );
   return rows.map((r) => r.p);
}

describe("--init and the retrieval caches", () => {
   let db: DuckDBConnection;

   beforeEach(async () => {
      await fs.mkdir(TEST_DB_DIR, { recursive: true });
      db = new DuckDBConnection(
         path.join(TEST_DB_DIR, `${Date.now()}-${Math.random()}.db`),
      );
      await db.initialize();
      await initializeSchema(db);
   });

   afterEach(async () => {
      await db.close();
      await fs.rm(TEST_DB_DIR, { recursive: true, force: true });
   });

   it("keeps every table the engine writes", () => {
      for (const table of ENGINE_TABLES) {
         expect(RETRIEVAL_CACHE_TABLES).toContain(table);
      }
   });

   it("keeps the chat model's stored questions through --init, and drops the configuration", async () => {
      await seedQuestions(db, "env", "pkg");
      await db.run(
         `INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('e1', 'env', '/x', now(), now())`,
      );
      await initializeSchema(db, true);
      expect(await readPackages(db)).toEqual(["env/pkg"]);
      expect(await db.all(`SELECT * FROM environments`)).toEqual([]);
   });

   it("deletes the rows of a package neither a record nor the config names", async () => {
      await seedQuestions(db, "env", "kept");
      await seedQuestions(db, "env", "removed");
      await seedQuestions(db, "gone", "kept");
      await deleteUnnamedRetrievalRows(db, [
         { environment: "env", packages: ["kept"] },
      ]);
      expect(await readPackages(db)).toEqual(["env/kept"]);
   });

   it("empties what 0.32.x left, for a package that is served too", async () => {
      const rows = {
         catalog_embeddings: "'n', 'f', 'h', 'm', 1, [1.0], now()",
         value_embeddings: "'n', 'f', 'h', 'm', 1, [1.0], now()",
         dimension_value_reads: "'d', '', 'k', false, '[]', now()",
         source_summaries: "'m.malloy', 's', 'h', 'm', 's', 's', now()",
      };
      for (const [table, values] of Object.entries(rows)) {
         await db.run(`INSERT INTO ${table} VALUES ('env', 'kept', ${values})`);
      }
      await seedQuestions(db, "env", "kept");
      await deleteUnnamedRetrievalRows(db, [
         { environment: "env", packages: ["kept"] },
      ]);
      for (const table of Object.keys(rows)) {
         expect(await db.all(`SELECT 1 FROM ${table}`)).toEqual([]);
      }
      expect(await readPackages(db)).toEqual(["env/kept"]);
   });

   it("deletes every row when the config serves nothing", async () => {
      await seedQuestions(db, "env", "pkg");
      await deleteUnnamedRetrievalRows(db, []);
      expect(await readPackages(db)).toEqual([]);
   });
});
