// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A store with schema claims and credentials, opened by 0.31.3, and by this
 * release again. 0.31.3 knows the migrations through 0041 and neither a schema
 * claim nor a credential. What it deletes and reads is kept here as it is
 * there, since this release may change its own. Runs on the backend the run
 * names (spec_catalog.ts).
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { openSpecDriver } from "../../test_helpers/spec_catalog";
import type { CatalogDriver } from "../catalog_driver";
import type {
   CredentialInput,
   ResourceRepository,
   SchemaKey,
} from "../DatabaseInterface";
import { catalogHash } from "../../service/connections/types";
import { createDuckDBRepository } from "../duckdb/DuckDBRepository";
import { initializeSchema } from "../duckdb/schema";
import { sweepOrphanSecrets } from "../secrets";
import { clearStaleAfterOlderRelease } from "../store_mark";
import { MIGRATIONS } from "./index";
import { migrationLabel } from "./migration";
import { migrate, readLedger, StoreSchemaMismatchError } from "./runner";

const RELEASE_031 = MIGRATIONS.filter((m) => m.id <= 41);
const RELEASE_032 = MIGRATIONS.filter((m) => m.id <= 46);
const SINCE_031 = MIGRATIONS.filter((m) => m.id > 41).map(migrationLabel);
/** What 0042 to 0045 drop, which 0.31.3 lists as retired. */
const RETIRED_0313 = [
   "catalog_edges",
   "catalog_nodes",
   "dimension_values",
   "entity_embeddings",
   "entity_keyphrases",
   "incremental_ledger",
   "packages.manifest_path",
   "packages.metadata",
   "version_contracts.contracts_malloy",
   "versions.git_commit_sha",
   "versions.host_owned",
];
const AT = "2030-01-01T00:00:00.000Z";
const MARK = "publisher:store-mark-0310";
const ACME: SchemaKey = {
   catalog: catalogHash({
      catalog: { postgresConnection: { host: "pg", databaseName: "lake" } },
   })!,
   schemaName: "acme",
};
const HOLDER = { environmentId: "e1", packageName: "sales" };

const CREDENTIAL: CredentialInput = {
   name: "acme",
   settings: {
      hosts: ["a.example.com"],
      methods: ["GET"],
      auth: { type: "bearer" },
   },
   secrets: { token: "t" },
};

let db: CatalogDriver;
let close: () => Promise<void>;
let repo: ResourceRepository;

beforeEach(async () => {
   ({ db, close } = await openSpecDriver());
   await boot();
   repo = createDuckDBRepository(db);
   await db.run(
      `INSERT INTO environments (id, name, path, created_at, updated_at)
       VALUES ('e1', 'env', '/env', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
      [AT, AT],
   );
});

afterEach(async () => {
   await close();
});

/** A boot of this release, as StorageManager opens the store. */
async function boot() {
   const outcome = await migrate(db);
   await initializeSchema(db);
   await sweepOrphanSecrets(db);
   return outcome;
}

/**
 * A boot of 0.31.3: its migrations, its look for the mark, which clears stored
 * bindings when it is gone, and its cleanup (sweepOrphanSecrets,
 * storage/secrets.ts). Its shape check passes over RETIRED_0313, which its
 * migrations declare and this release's drop.
 */
async function boot0313() {
   const before = await readLedger(db);
   const refused = await migrate(db, RELEASE_031).then(
      () => undefined,
      (error: unknown) => error,
   );
   expect(refused).toBeInstanceOf(StoreSchemaMismatchError);
   const lacking = (refused as StoreSchemaMismatchError).differences;
   expect(lacking.map((d) => d.split(" ")[0]).sort()).toEqual(RETIRED_0313);
   expect(await readLedger(db)).toEqual(before);
   expect(await marks()).toBe(1);
   await db.run(
      "DELETE FROM syncs WHERE environment_id <> ? AND environment_id NOT IN (SELECT id FROM environments)",
      [MARK],
   );
   for (const [table, id] of [
      ["connections", "id"],
      ["storage_destinations", "id"],
      ["syncs", "environment_id || '/' || name"],
   ]) {
      const prefix = `${table}/`;
      await db.run(
         `DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || ${id} FROM ${table})`,
         [prefix.length, prefix, prefix],
      );
   }
}

/** 0.31.3 deletes the environment, by the tables that it knows. */
async function delete031(id: string) {
   for (const table of ["materializations", "syncs"]) {
      await db.run(`DELETE FROM ${table} WHERE environment_id = ?`, [id]);
   }
   await db.run("DELETE FROM environments WHERE id = ?", [id]);
}

/** 0.31.3, as 0.32.x, stores a sync, with its secret. */
async function sync031() {
   await db.run(
      `INSERT INTO syncs (environment_id, name, source, package_name, settings, secret_ref, created_at, updated_at)
       VALUES ('e1', 's1', 'twilio', 'sales', '{}', 'syncs/e1/s1', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
      [AT, AT],
   );
   await db.run(
      "INSERT INTO secrets (ref, ciphertext, created_at, updated_at) VALUES ('syncs/e1/s1', 'x', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))",
      [AT, AT],
   );
}

const count = async (
   table: string,
   where = "1 = 1",
   params: (string | number)[] = [],
) =>
   (await db.all(`SELECT 1 AS n FROM ${table} WHERE ${where}`, params)).length;
const marks = () => count("syncs", "environment_id = ?", [MARK]);
const secretsOf = (prefix: string) =>
   count("secrets", "left(ref, ?) = ?", [prefix.length, prefix]);

const claim = (packageName: string, environmentId = "e1") =>
   repo.claimSchema({ ...ACME, environmentId, packageName, takeUnowned: true });

/** A connection and a storage destination, each with its secret. */
async function entriesWithSecrets() {
   await repo.createConnection({
      environmentId: "e1",
      name: "w",
      type: "postgres",
      config: {
         name: "w",
         type: "postgres",
         postgresConnection: { host: "h", password: "pw-connection" },
      },
   });
   await repo.upsertStorageDestination({
      environmentId: "e1",
      name: "dest",
      type: "ducklake",
      config: {
         ducklakeConnection: {
            catalog: { postgresConnection: { password: "pw-destination" } },
         },
      },
   });
}

/** Every secret but a sync's, as stored. */
const otherSecrets = () =>
   db.all(
      "SELECT ref, ciphertext FROM secrets WHERE left(ref, 6) <> 'syncs/' ORDER BY ref",
   );

describe("a store 0.32.x wrote, opened by this release", () => {
   it("loses its syncs and their secrets, and keeps the mark, its bindings and every other secret", async () => {
      const at032 = await openSpecDriver();
      const outer = { db, repo };
      db = at032.db;
      repo = createDuckDBRepository(db);
      try {
         await migrate(db, RELEASE_032);
         await db.run(
            `INSERT INTO environments (id, name, path, created_at, updated_at)
             VALUES ('e1', 'env', '/env', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
            [AT, AT],
         );
         await clearStaleAfterOlderRelease(db);
         await db.run(
            "INSERT INTO version_bindings (environment_id, package_name, version_id, content_hash, manifest_path, manifest_digest, binding) VALUES ('e1', 'sales', '1.0.0', 'c', 'm', 'd', 'b')",
         );
         await entriesWithSecrets();
         await sync031();
         const others = await otherSecrets();
         expect(others).toHaveLength(2);

         expect((await boot()).applied).toEqual([
            "0047_schema_claims",
            "0048_credentials",
            "0049_empty_syncs",
         ]);
         expect(await count("syncs")).toBe(1);
         expect(await marks()).toBe(1);
         expect(await secretsOf("syncs/")).toBe(0);
         expect(await otherSecrets()).toEqual(others);
         expect(await count("version_bindings")).toBe(1);
      } finally {
         ({ db, repo } = outer);
         await at032.close();
      }
   });
});

describe("a store with claims and credentials, opened by 0.31.3 and by this release again", () => {
   it("opens there, and applies each later migration once", async () => {
      expect(
         (await readLedger(db))
            .filter((row) => row.version > 41)
            .map(({ version, name, compatible_with_prior }) => [
               migrationLabel({ id: version, name }),
               compatible_with_prior,
            ]),
      ).toEqual(SINCE_031.map((label) => [label, true]));
      await boot0313();
      expect((await boot()).applied).toEqual([]);
      expect(await marks()).toBe(1);
   });

   it("opens on 0.32.x and here again, with its claims, credentials and mark", async () => {
      await claim("sales");
      await repo.updateCredentials("env", () => [CREDENTIAL]);
      const credentials = await repo.listCredentials("e1");
      expect((await migrate(db, RELEASE_032)).applied).toEqual([]);
      expect((await boot()).applied).toEqual([]);
      expect(await marks()).toBe(1);
      expect(await repo.listCredentials("e1")).toEqual(credentials);
      expect(await secretsOf("credentials/")).toBe(1);
      expect(await claim("marketing")).toEqual(HOLDER);
   });

   it("keeps the claim of a schema, and a credential with its secret, which 0.31.3 reads none of", async () => {
      expect(await claim("sales")).toEqual(HOLDER);
      await repo.updateCredentials("env", () => [CREDENTIAL]);
      const credentials = await repo.listCredentials("e1");
      expect(credentials).toHaveLength(1);
      expect(await secretsOf("credentials/")).toBe(1);

      await boot0313();
      await boot();
      expect(await repo.listCredentials("e1")).toEqual(credentials);
      expect(await secretsOf("credentials/")).toBe(1);
      expect(await claim("marketing")).toEqual(HOLDER);
   });

   it("frees the claims, and deletes the credentials, of an environment that 0.31.3 deleted", async () => {
      await claim("sales");
      await repo.updateCredentials("env", () => [CREDENTIAL]);
      await boot0313();
      await delete031("e1");
      expect(await count("schema_claims")).toBe(1);
      expect(await count("credentials")).toBe(1);

      await boot();
      expect(await count("credentials")).toBe(0);
      expect(await secretsOf("credentials/")).toBe(0);
      expect(await repo.getSchemaOwner(ACME)).toBeNull();
      await db.run(
         `INSERT INTO environments (id, name, path, created_at, updated_at)
          VALUES ('e2', 'env', '/env', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
         [AT, AT],
      );
      expect(await claim("marketing", "e2")).toEqual({
         environmentId: "e2",
         packageName: "marketing",
      });
   });

   it("deletes the syncs that 0.31.3 stored, with their secrets, and never the mark or another secret", async () => {
      await entriesWithSecrets();
      await repo.updateCredentials("env", () => [CREDENTIAL]);
      const others = await otherSecrets();
      expect(others).toHaveLength(3);
      await boot0313();
      await sync031();
      await boot0313();
      expect(await count("syncs", "name = 's1'")).toBe(1);
      expect(await secretsOf("syncs/")).toBe(1);

      await boot();
      expect(await count("syncs")).toBe(1);
      expect(await marks()).toBe(1);
      expect(await secretsOf("syncs/")).toBe(0);
      expect(await otherSecrets()).toEqual(others);
   });

   it("keeps the stored bindings, since the mark stays", async () => {
      await db.run(
         "INSERT INTO version_bindings (environment_id, package_name, version_id, content_hash, manifest_path, manifest_digest, binding) VALUES ('e1', 'sales', '1.0.0', 'c', 'm', 'd', 'b')",
      );
      await boot0313();
      await boot();
      expect(await count("version_bindings")).toBe(1);
   });
});
