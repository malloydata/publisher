// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Behaviour matrix row up-projects: a publisher.db written before the
 * projects-to-environments rename (release 0.0.195, built through its own API
 * by tests/fixtures/stores/generate_projects_store.ts), opened by this build
 * without --initialize-storage.
 *
 * Today migration 0001 drops the legacy tables at boot, logging one warning:
 * the projects, connections and packages created over the API are gone, the
 * server reaches ready, and no backup of the file is made. The target is that
 * such a store is refused with a coded init error and left as it was, as a
 * store from a newer release is (PUBLISHER_STORE_TOO_NEW and its siblings).
 *
 * The refusal test is a known failure, skipped unless
 * DURABILITY_KNOWN_FAILURES=1: #2274.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { type SpawnedServer } from "../../harness/spawn_server";
import { boot, settle } from "../durability/helpers";

const FIXTURE = path.resolve(
   import.meta.dir,
   "../../fixtures/stores/publisher-0.0.195.db.gz",
);

const knownFailure =
   process.env.DURABILITY_KNOWN_FAILURES === "1" ? it : it.skip;

let root: string;
let server: SpawnedServer | undefined;

beforeEach(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "up-projects-"));
   fs.writeFileSync(
      path.join(root, "publisher.db"),
      Bun.gunzipSync(fs.readFileSync(FIXTURE)),
   );
});

afterEach(async () => {
   await server?.stop();
   server = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

/** What the store holds, read with no server on it: table to row count. */
async function storeRows(): Promise<Record<string, number>> {
   const { DuckDBInstance } = await import("@duckdb/node-api");
   const instance = await DuckDBInstance.create(
      path.join(root, "publisher.db"),
   );
   const connection = await instance.connect();
   try {
      const tables = (
         await connection.runAndReadAll(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' ORDER BY 1",
         )
      )
         .getRowObjectsJS()
         .map((r) => String(r.table_name));
      const rows: Record<string, number> = {};
      for (const table of tables) {
         const n = (
            await connection.runAndReadAll(
               `SELECT count(*) AS n FROM "${table}"`,
            )
         ).getRowObjectsJS()[0].n;
         rows[table] = Number(n);
      }
      return rows;
   } finally {
      connection.closeSync();
      instance.closeSync();
   }
}

describe("up-projects: a store from before the projects-to-environments rename", () => {
   it("the fixture holds API-created state in the legacy schema", async () => {
      const rows = await storeRows();
      expect(rows.environments).toBeUndefined();
      expect(rows.projects).toBe(1);
      expect(rows.packages).toBe(1);
      expect(rows.connections).toBe(1);
   });

   knownFailure(
      "known failure (#2274): is refused with a coded init error, the file untouched, instead of dropping the legacy tables",
      async () => {
         const before = await storeRows();
         server = await boot(root);
         const settled = await settle(server);
         const log = server.output();
         await server.stop();
         server = undefined;
         const after = await storeRows();

         // Refused, as a store from a newer release is: a coded init error ...
         expect(settled.state).toBe("init-failed");
         expect(settled.state === "init-failed" && settled.line).toMatch(
            /PUBLISHER_STORE_[A-Z_]+/,
         );
         // ... and nothing dropped or rewritten.
         expect(log).not.toContain("Dropping legacy tables");
         expect(after).toEqual(before);
      },
   );
});
