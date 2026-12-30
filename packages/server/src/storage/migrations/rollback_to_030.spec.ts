// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A store that goes from 0.30.x to 0.31.x, back to 0.30.x, and forward to
 * this release, which 0.30.x can no longer open. 0.30.x knows the migrations
 * through 0040 and 0.31.x through 0041, so migrating with those is
 * what a boot of each does, and the statements it writes with are kept here as it
 * issues them, since this release may change its own. Runs on the backend the
 * run names, embedded or Postgres (spec_catalog.ts).
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { contractRowGuard } from "../../service/address/contract_row_guard";
import { openSpecDriver } from "../../test_helpers/spec_catalog";
import type { CatalogDriver } from "../catalog_driver";
import { createDuckDBRepository } from "../duckdb/DuckDBRepository";
import { initializeSchema } from "../duckdb/schema";
import { sweepOrphanSecrets } from "../secrets";
import {
   clearStaleAfterOlderRelease,
   STORE_MARK_ENVIRONMENT,
} from "../store_mark";
import { MIGRATIONS } from "./index";
import { migrate, readLedger } from "./runner";

const RELEASE_030 = MIGRATIONS.filter((m) => m.id <= 40);
const RELEASE_031 = MIGRATIONS.filter((m) => m.id <= 41);
const LABEL = "0041_bindings_contracts_observations";
const KEY: [string, string, string] = ["e1", "sales", "1.0.0"];
const WHERE = "environment_id = ? AND package_name = ? AND version_id = ?";
const AT = "2030-01-01T00:00:00.000Z";
const TABLES_OF_030 = [
   "environments",
   "packages",
   "versions",
   "version_contracts",
   "version_input_checks",
];

let db: CatalogDriver;
let close: () => Promise<void>;
/** The columns 0.30.x declares, by table. */
let columnsOf030: Map<string, string[]>;

beforeEach(async () => {
   ({ db, close } = await openSpecDriver());
   await boot030();
   columnsOf030 = new Map();
   for (const table of TABLES_OF_030) {
      columnsOf030.set(table, await columnsOf(table));
   }
   await publish030("content-1");
   await capture030("content-1", "contract-1");
   await db.run(
      `INSERT INTO version_input_checks (environment_id, package_name, version_id, content_hash, check_state, updated_at)
       VALUES ('e1', 'sales', '1.0.0', 'content-1', '{}', CAST(? AS TIMESTAMP))`,
      [AT],
   );
});

afterEach(async () => {
   await close();
});

/**
 * A boot of 0.30.x: its migrations, its check of the store's shape, and the
 * first statement of its cleanup, which runs before it loads a package.
 */
async function boot030() {
   const outcome = await migrate(db, RELEASE_030);
   // v0.30.0, sweepOrphanSecrets (storage/secrets.ts), as it is there. It
   // deletes the mark 0.31.0 and later leave (store_mark.ts), which is all that
   // tells the next open of this release that 0.30.x ran: every 0.30.x patch
   // must keep this statement.
   await db.run(
      "DELETE FROM syncs WHERE environment_id NOT IN (SELECT id FROM environments)",
   );
   return outcome;
}

/** A boot of 0.31.x, which 0.30.x can still follow. */
async function boot() {
   const outcome = await migrate(db, RELEASE_031);
   await clearStaleAfterOlderRelease(db);
   // v0.31.0, sweepOrphanSecrets, as it is there: this release's reads tables 0.31.x lacks.
   await db.run(
      "DELETE FROM syncs WHERE environment_id <> ? AND environment_id NOT IN (SELECT id FROM environments)",
      [STORE_MARK_ENVIRONMENT],
   );
   return outcome;
}

/** A boot of this release, as StorageManager opens the store. */
async function upgrade() {
   const outcome = await migrate(db);
   await initializeSchema(db);
   await sweepOrphanSecrets(db);
   return outcome;
}

const marks = async () =>
   (
      await db.all("SELECT name FROM syncs WHERE environment_id = ?", [
         STORE_MARK_ENVIRONMENT,
      ])
   ).length;

async function columnsOf(table: string): Promise<string[]> {
   const rows = await db.all<{ c: string }>(
      `SELECT column_name AS c FROM information_schema.columns
       WHERE table_catalog = current_database() AND table_schema = current_schema()
          AND table_name = ?
       ORDER BY ordinal_position`,
      [table],
   );
   return rows.map((row) => row.c);
}

/** Every value 0.30.x can read. */
async function rowsOf030(): Promise<Record<string, unknown[]>> {
   const rows: Record<string, unknown[]> = {};
   for (const [table, columns] of columnsOf030) {
      rows[table] = await db.all(`SELECT ${columns.join(", ")} FROM ${table}`);
      expect(rows[table]).toHaveLength(1);
   }
   return rows;
}

/** 0.30.x publishes the version with `content`, bound to a manifest. */
async function publish030(content: string): Promise<void> {
   await db.run(
      `INSERT INTO environments (id, name, path, created_at, updated_at)
       VALUES ('e1', 'env', '/env', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
      [AT, AT],
   );
   await db.run(
      `INSERT INTO packages (id, environment_id, name, manifest_path, latest_version, created_at, updated_at)
       VALUES ('p1', 'e1', 'sales', '', '1.0.0', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
      [AT, AT],
   );
   await db.run(
      `INSERT INTO versions (version_id, environment_id, package_name, dir_name, content_hash, manifest_path, archive_status, created_at, updated_at)
       VALUES ('1.0.0', 'e1', 'sales', '1.0.0', ?, 'gs://b/m1.json', 'unarchive', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
      [content, AT, AT],
   );
}

/** 0.30.x keeps the contract a load captured. */
async function capture030(content: string, contract: string): Promise<void> {
   await db.run(
      `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract, updated_at)
       VALUES (?, ?, ?, ?, ?, CAST(? AS TIMESTAMP))
       ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
          content_hash = excluded.content_hash,
          contract_location = CASE
             WHEN version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash
             THEN version_contracts.contract_location
          END,
          contract = excluded.contract,
          updated_at = excluded.updated_at`,
      [...KEY, content, contract, new Date().toISOString()],
   );
}

/** 0.30.x records where the version's host keeps its contract. */
async function locate030(content: string, location: string): Promise<void> {
   await db.run(
      `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract_location, updated_at)
       VALUES (?, ?, ?, ?, ?, CAST(? AS TIMESTAMP))
       ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
          contract = CASE
             WHEN excluded.content_hash IS NULL
                OR version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash
             THEN version_contracts.contract
          END,
          content_hash = coalesce(excluded.content_hash, version_contracts.content_hash),
          contract_location = excluded.contract_location,
          updated_at = excluded.updated_at`,
      [...KEY, content, location, new Date().toISOString()],
   );
}

describe("a store of 0.30.x, opened by 0.31.x, by 0.30.x, by 0.31.x again, and by this release", () => {
   it("keeps every value, and applies the migration once", async () => {
      const before = await rowsOf030();
      expect((await boot()).applied).toEqual([LABEL]);
      expect(await rowsOf030()).toEqual(before);

      const back = await boot030();
      expect(back).toEqual({ applied: [], newer: [LABEL] });
      expect(await rowsOf030()).toEqual(before);

      expect((await boot()).applied).toEqual([]);
      expect(await rowsOf030()).toEqual(before);

      await upgrade();
      expect((await readLedger(db)).map((row) => row.version)).toEqual(
         MIGRATIONS.map((m) => m.id),
      );
      // drop_retired.spec.ts reads the rows; 0.30.x refuses the store.
      const ledger = await readLedger(db);
      await expect(boot030()).rejects.toThrow("PUBLISHER_STORE_TOO_NEW");
      // 0.31.x knows 0041, so its mark does not refuse; the shape does, on the
      // releases before 0.31.3.
      await expect(boot()).rejects.toThrow("PUBLISHER_STORE_SCHEMA_MISMATCH");
      expect(await readLedger(db)).toEqual(ledger);
   });

   it("holds null in every added column of an old row", async () => {
      await boot();
      const added = (await columnsOf("version_contracts")).filter(
         (column) => !columnsOf030.get("version_contracts")!.includes(column),
      );
      expect(added.sort()).toEqual([
         "capture_requests",
         "contract_file",
         "contract_hash",
         "contract_named",
         "inputs_hash",
         "written_for",
      ]);
      const [row] = await db.all<Record<string, unknown>>(
         `SELECT ${added.join(", ")} FROM version_contracts`,
      );
      expect(Object.values(row)).toEqual(added.map(() => null));
   });

   it("leaves the observations of tables as they were", async () => {
      await boot();
      const observations = () =>
         db.all<Record<string, unknown>>("SELECT * FROM input_observations");
      // A finished check of a table that is there, and a first one that did
      // not finish.
      await db.run(
         `INSERT INTO input_observations (environment_id, connection_name, input_key, connection_identity, reader_version, last_attempt, checked_at, observed_schema, changed_at)
          VALUES ('e1', 'warehouse', 'k1', 'identity', 1, CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP), '{"format":1}', CAST(? AS TIMESTAMP)),
                 ('e1', 'warehouse', 'k2', 'identity', 1, CAST(? AS TIMESTAMP), NULL, NULL, NULL)`,
         [AT, AT, AT, AT],
      );
      const written = await observations();
      expect(written).toHaveLength(2);
      await boot030();
      await boot();
      expect(await observations()).toEqual(written);

      await upgrade();
      expect(await observations()).toEqual(written);
      await createDuckDBRepository(db).deleteEnvironment("e1");
      expect(await observations()).toEqual([]);
   });
});

describe("version_contracts after a stay on 0.30.x", () => {
   interface Row {
      content_hash: string | null;
      contract: string | null;
      contract_location: string | null;
      contract_file: string | null;
      written_for: string | null;
   }

   /** The new contract, where the row's guard still matches; else undefined. */
   async function contractInForce(): Promise<string | null | undefined> {
      const [row] = await db.all<Row>(
         "SELECT content_hash, contract, contract_location, contract_file, written_for FROM version_contracts",
      );
      return row.written_for ===
         contractRowGuard({
            contentHash: row.content_hash,
            contract: row.contract,
            contractLocation: row.contract_location,
         })
         ? row.contract_file
         : undefined;
   }

   /** This release writes the version's contract, beside what the row holds. */
   async function writeContract(contractLocation: string | null) {
      await db.run(
         `UPDATE version_contracts SET contract_file = 'file-1', contract_hash = 'hash-1', contract_named = true, inputs_hash = 'inputs-1', written_for = ? WHERE ${WHERE}`,
         [
            contractRowGuard({
               contentHash: "content-1",
               contract: "contract-1",
               contractLocation,
            }),
            ...KEY,
         ],
      );
      expect(await contractInForce()).toBe("file-1");
   }

   describe("without a location", () => {
      beforeEach(async () => {
         await boot();
         expect(await contractInForce()).toBeUndefined();
         await writeContract(null);
         await boot030();
      });

      it("is still in force when 0.30.x changed nothing, or wrote the same again", async () => {
         await capture030("content-1", "contract-1");
         await upgrade();
         expect(await contractInForce()).toBe("file-1");
      });

      it("is ignored once 0.30.x changed the contract", async () => {
         await capture030("content-1", "contract-2");
         await upgrade();
         expect(await contractInForce()).toBeUndefined();
      });

      it("is ignored once 0.30.x gave it a location, by the guard alone", async () => {
         await locate030("content-1", "/roots/b.json");
         expect(await contractInForce()).toBeUndefined();
         await upgrade();
         expect(await contractInForce()).toBeUndefined();
      });

      it("is ignored once 0.30.x changed the content, and that alone", async () => {
         await db.run(
            `UPDATE version_contracts SET content_hash = 'content-2' WHERE ${WHERE}`,
            KEY,
         );
         await upgrade();
         expect(await contractInForce()).toBeUndefined();
      });
   });

   describe("with a location", () => {
      beforeEach(async () => {
         await locate030("content-1", "/roots/a.json");
         await boot();
         await writeContract("/roots/a.json");
      });

      it("is still in force when this release opens the store again", async () => {
         await boot();
         expect(await contractInForce()).toBe("file-1");
      });

      it("is ignored after a stay, even one that wrote the same location again: the file there may be another", async () => {
         await boot030();
         await locate030("content-1", "/roots/a.json");
         // Nothing in the row says so.
         expect(await contractInForce()).toBe("file-1");
         await upgrade();
         expect(await contractInForce()).toBeUndefined();
      });
   });
});

describe("version_bindings", () => {
   const bind = () =>
      db.run(
         `INSERT INTO version_bindings (environment_id, package_name, version_id, content_hash, manifest_path, manifest_digest, binding)
          SELECT environment_id, package_name, version_id, content_hash, manifest_path, 'digest-1', 'binding-1'
          FROM versions`,
      );
   const kept = async () =>
      (await db.all("SELECT version_id FROM version_bindings")).length;
   /** The bindings that count: of the content and manifest the version has now. */
   const inForce = async () =>
      (
         await db.all<{ binding: string }>(
            `SELECT b.binding FROM version_bindings b JOIN versions v
                ON v.environment_id = b.environment_id AND v.package_name = b.package_name AND v.version_id = b.version_id
             WHERE b.content_hash = v.content_hash
                AND b.manifest_path IS NOT DISTINCT FROM v.manifest_path`,
         )
      ).map((row) => row.binding);

   beforeEach(async () => {
      await boot();
      await bind();
   });

   it("counts when this release opens the store again, whatever it wrote to the version", async () => {
      const repository = createDuckDBRepository(db);
      await db.run(
         `INSERT INTO versions (version_id, environment_id, package_name, dir_name, content_hash, archive_status, created_at, updated_at)
          VALUES ('2.0.0', 'e1', 'sales', '2.0.0', 'content-9', 'unarchive', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
         [AT, AT],
      );
      await repository.setLatestVersion("e1", "sales", "2.0.0");
      await repository.setVersionArchived(...KEY, true);
      await repository.setVersionArchived(...KEY, false);
      await repository.setLatestVersion("e1", "sales", "1.0.0");
      await repository.setVersionFiles(...KEY, "{}");
      await repository.setVersionRestoreStatus(...KEY, "hash_mismatch");
      await repository.markVersionHostOwned(...KEY);
      await boot();
      expect(await inForce()).toEqual(["binding-1"]);
   });

   it("is gone after a stay in which 0.30.x bound the same path again", async () => {
      await boot030();
      // As 0.30.x's setManifestPath writes it: the manifest there may be another.
      await db.run(
         `UPDATE versions SET revision = coalesce(revision, 1) + 1, manifest_path = ?, host_owned = coalesce(host_owned, owner LIKE 'host:%'), updated_at = ? WHERE ${WHERE}`,
         ["gs://b/m1.json", new Date().toISOString(), ...KEY],
      );
      // Nothing in the rows says so.
      expect(await inForce()).toEqual(["binding-1"]);
      await upgrade();
      expect(await kept()).toBe(0);
   });

   it("is gone after a stay that wrote nothing: a restart binds a manifest rewritten in place", async () => {
      await boot030();
      await boot();
      expect(await kept()).toBe(0);

      await bind();
      await upgrade();
      expect(await inForce()).toEqual(["binding-1"]);
   });

   it("does not count for another manifest, nor for other content", async () => {
      await db.run(`UPDATE versions SET manifest_path = ? WHERE ${WHERE}`, [
         "gs://b/m2.json",
         ...KEY,
      ]);
      expect(await inForce()).toEqual([]);
      await db.run(
         `UPDATE versions SET manifest_path = ?, content_hash = 'content-2' WHERE ${WHERE}`,
         ["gs://b/m1.json", ...KEY],
      );
      expect(await inForce()).toEqual([]);
   });

   it("stays, with no mark set, when the open fails between the deletes and the mark", async () => {
      await db.run(
         `UPDATE version_contracts SET contract_location = '/roots/a.json', written_for = 'guard-1' WHERE ${WHERE}`,
         KEY,
      );
      const writtenFor = async () =>
         (
            await db.all<{ written_for: string | null }>(
               "SELECT written_for FROM version_contracts",
            )
         )[0].written_for;
      await boot030();
      const transaction: CatalogDriver["transaction"] = (fn) =>
         db.transaction((tx) =>
            fn({
               run: async (q, p) => {
                  if (q.startsWith("INSERT INTO syncs")) {
                     throw new Error("the store went away");
                  }
                  await tx.run(q, p);
               },
               all: (q, p) => tx.all(q, p),
               get: (q, p) => tx.get(q, p),
            }),
         );
      // Every other call is the driver's own: an open on Postgres makes some
      // that CatalogDriver does not name.
      const failing = new Proxy(db, {
         get(target, prop) {
            if (prop === "transaction") return transaction;
            const value = Reflect.get(target, prop) as unknown;
            return typeof value === "function"
               ? (value.bind(target) as unknown)
               : value;
         },
      });
      await expect(initializeSchema(failing)).rejects.toThrow(
         "the store went away",
      );
      expect(await marks()).toBe(0);
      expect(await kept()).toBe(1);
      expect(await writtenFor()).toBe("guard-1");
      await upgrade();
      expect(await marks()).toBe(1);
      expect(await kept()).toBe(0);
      expect(await writtenFor()).toBeNull();
   });

   it("goes with its version", async () => {
      await createDuckDBRepository(db).deleteVersion(...KEY);
      expect(await kept()).toBe(0);
   });

   it("goes with its package", async () => {
      await createDuckDBRepository(db).deletePackage("p1");
      expect(await kept()).toBe(0);
   });

   it("goes with its environment", async () => {
      await upgrade();
      expect(await kept()).toBe(1);
      await createDuckDBRepository(db).deleteEnvironment("e1");
      expect(await kept()).toBe(0);
   });
});

describe("the store's mark", () => {
   it("is set by the first open of this release, once, and removed by 0.30.x", async () => {
      expect(await marks()).toBe(0);
      await boot();
      await boot();
      expect(await marks()).toBe(1);
      await boot030();
      expect(await marks()).toBe(0);
   });

   it("is removed by 0.30.x in a store with no environment too, and set again", async () => {
      await boot();
      // This release's own delete reads tables that 0.31.x lacks.
      for (const table of [
         "version_input_checks",
         "version_contracts",
         "versions",
         "packages",
      ]) {
         await db.run(`DELETE FROM ${table} WHERE environment_id = 'e1'`);
      }
      await db.run("DELETE FROM environments WHERE id = 'e1'");
      expect(await db.all("SELECT id FROM environments")).toEqual([]);
      expect(await marks()).toBe(1);
      await boot030();
      expect(await marks()).toBe(0);
      await upgrade();
      expect(await marks()).toBe(1);
   });

   it("is left by this release's own cleanup, which still removes the syncs of an environment that is gone", async () => {
      await upgrade();
      await db.run(
         `INSERT INTO syncs (environment_id, name, source, package_name, settings, created_at, updated_at)
          VALUES ('gone', 's1', 'twilio', 'sales', '{}', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
         [AT, AT],
      );
      await sweepOrphanSecrets(db);
      expect(await db.all("SELECT environment_id FROM syncs")).toEqual([
         { environment_id: STORE_MARK_ENVIRONMENT },
      ]);
   });
});
