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

/** 0.31.3 stores a sync, with its secret. */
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

   it("keeps the sync that 0.31.3 stored, with its secret, and the mark", async () => {
      await boot0313();
      await sync031();
      await boot0313();
      expect(await count("syncs", "name = 's1'")).toBe(1);
      expect(await secretsOf("syncs/")).toBe(1);

      await boot();
      expect(await count("syncs", "name = 's1'")).toBe(1);
      expect(await marks()).toBe(1);
      expect(await secretsOf("syncs/")).toBe(1);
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
