// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What every open of the store deletes: the secret of each row that is gone, and
 * the syncs a rolled-back release left. The store's mark (store_mark.ts) stays:
 * this release and every later one must spare it.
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
         "DELETE FROM credentials WHERE environment_id NOT IN (SELECT id FROM environments)",
      ],
      ["DELETE FROM secrets WHERE left(ref, 6) = 'syncs/'"],
      ["DELETE FROM syncs WHERE environment_id <> ?", [STORE_MARK_ENVIRONMENT]],
      [
         "DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || id FROM connections)",
         [12, "connections/", "connections/"],
      ],
      [
         "DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || id FROM storage_destinations)",
         [21, "storage_destinations/", "storage_destinations/"],
      ],
      [
         "DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || environment_id || '/' || name FROM credentials)",
         [12, "credentials/", "credentials/"],
      ],
   ];
   expect(await open()).toEqual(sweep);
   expect(await open()).toEqual(sweep);
});

it("deletes, at an open, each sync but the store's mark, a credential whose environment is gone, every sync's secret and the secret of each kind whose row is gone, and no other", async () => {
   await open();
   await inStore(async (db) => {
      await db.run(
         "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('live', 'live', '/live', now(), now())",
      );
      for (const environment of ["live", "gone"]) {
         await db.run(
            "INSERT INTO syncs (environment_id, name, source, package_name, settings, created_at, updated_at) VALUES (?, 's', 'src', 'pkg', '{}', now(), now())",
            [environment],
         );
      }
      // Its secret, `credentials/gone/c` below, goes only once this row has.
      await db.run(
         "INSERT INTO credentials (environment_id, name, settings, created_at, updated_at) VALUES ('gone', 'c', '{}', now(), now())",
      );
      for (const ref of [
         "connections/gone",
         "storage_destinations/gone",
         "syncs/live/s",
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
      syncs: await db.all("SELECT environment_id FROM syncs"),
      credentials: await db.all("SELECT name FROM credentials"),
      secrets: await db.all("SELECT ref FROM secrets"),
   }));
   expect(left).toEqual({
      syncs: [{ environment_id: STORE_MARK_ENVIRONMENT }],
      credentials: [],
      secrets: [{ ref: "later_kind/kept" }],
   });
});
