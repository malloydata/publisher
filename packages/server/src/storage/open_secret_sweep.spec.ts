// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What every open of the store deletes of rows that are gone. The store's mark
 * (store_mark.ts) stays: this release and every later one must spare it.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DuckDBConnection } from "./duckdb/DuckDBConnection";
import { StorageManager } from "./StorageManager";
import { STORE_MARK_ENVIRONMENT } from "./store_mark";

let dir: string;
beforeEach(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "open-secret-sweep-"));
});
afterEach(() => {
   fs.rmSync(dir, { recursive: true, force: true });
});

/** Open the store once, and return the sweep's statements that open ran. */
async function open(): Promise<unknown[][]> {
   const run = spyOn(DuckDBConnection.prototype, "run");
   const manager = new StorageManager({
      type: "duckdb",
      duckdb: { path: path.join(dir, "publisher.db") },
   });
   try {
      await manager.initialize();
      return run.mock.calls
         .filter(([sql]) =>
            /^\s*DELETE FROM (secrets|syncs|credentials)\b/i.test(sql),
         )
         .map(([sql, params]) => (params ? [sql, params] : [sql]));
   } finally {
      run.mockRestore();
      await manager.close();
   }
}

async function inStore<T>(work: (db: DuckDBConnection) => Promise<T>) {
   const db = new DuckDBConnection(path.join(dir, "publisher.db"));
   await db.initialize();
   try {
      return await work(db);
   } finally {
      await db.close();
   }
}

it("runs the same statements at every open, the first and each later one", async () => {
   const sweep = [
      [
         "DELETE FROM syncs WHERE environment_id <> ? AND environment_id NOT IN (SELECT id FROM environments)",
         [STORE_MARK_ENVIRONMENT],
      ],
      [
         "DELETE FROM credentials WHERE environment_id NOT IN (SELECT id FROM environments)",
      ],
      [
         "DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || id FROM connections)",
         [12, "connections/", "connections/"],
      ],
      [
         "DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || id FROM storage_destinations)",
         [21, "storage_destinations/", "storage_destinations/"],
      ],
      [
         "DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || environment_id || '/' || name FROM syncs)",
         [6, "syncs/", "syncs/"],
      ],
      [
         "DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || environment_id || '/' || name FROM credentials)",
         [12, "credentials/", "credentials/"],
      ],
   ];
   expect(await open()).toEqual(sweep);
   expect(await open()).toEqual(sweep);
});

it("deletes, at an open, a sync and a credential whose environment is gone, and the secret of each kind whose row is gone, and no other", async () => {
   await open();
   await inStore(async (db) => {
      // Their secrets, `syncs/gone/s` and `credentials/gone/c` below, go only once these rows have.
      await db.run(
         "INSERT INTO syncs (environment_id, name, source, package_name, settings, created_at, updated_at) VALUES ('gone', 's', 'src', 'pkg', '{}', now(), now())",
      );
      await db.run(
         "INSERT INTO credentials (environment_id, name, settings, created_at, updated_at) VALUES ('gone', 'c', '{}', now(), now())",
      );
      for (const ref of [
         "connections/gone",
         "storage_destinations/gone",
         "syncs/gone/s",
         "credentials/gone/c",
         "later_kind/kept",
      ]) {
         await db.run(
            "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, '{}', NULL, now(), now())",
            [ref],
         );
      }
   });
   await open();
   const left = await inStore(async (db) => ({
      syncs: await db.all("SELECT name FROM syncs WHERE environment_id <> ?", [
         STORE_MARK_ENVIRONMENT,
      ]),
      credentials: await db.all("SELECT name FROM credentials"),
      secrets: await db.all("SELECT ref FROM secrets"),
   }));
   expect(left).toEqual({
      syncs: [],
      credentials: [],
      secrets: [{ ref: "later_kind/kept" }],
   });
});
