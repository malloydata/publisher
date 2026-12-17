// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, step 3: connections' and destinations' storage-owned
// settings beside their config, and their secrets split out.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import { splitSettings, sweepOrphanSecrets, writeSettings } from "../secrets";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { createDuckDBRepository } from "./DuckDBRepository";

const warehouse = (password?: string) => ({
   name: "w",
   type: "postgres",
   resource: "/api/v0/environments/env/connections/w",
   postgresConnection: {
      host: "db.internal",
      port: 5432,
      userName: "u",
      ...(password !== undefined ? { password } : {}),
   },
});

describe("splitSettings", () => {
   it("keeps the settings, without the entry's own columns or any secret, and the secrets at their paths", () => {
      expect(
         splitSettings({
            ...warehouse("hunter2"),
            withheldFields: ["password"],
         }),
      ).toEqual({
         settings: {
            schemaVersion: 1,
            postgresConnection: {
               host: "db.internal",
               port: 5432,
               userName: "u",
            },
         },
         secrets: { postgresConnection: { password: "hunter2" } },
      });
      expect(splitSettings(warehouse()).secrets).toBeNull();
   });

   it("splits inside arrays, keeping each element's index in both", () => {
      expect(
         splitSettings({
            duckdbConnection: {
               attachedDatabases: [
                  { name: "local", type: "duckdb" },
                  {
                     name: "lake",
                     s3Connection: { accessKeyId: "AK", secretAccessKey: "SK" },
                  },
               ],
            },
         }),
      ).toEqual({
         settings: {
            schemaVersion: 1,
            duckdbConnection: {
               attachedDatabases: [
                  { name: "local", type: "duckdb" },
                  { name: "lake", s3Connection: { accessKeyId: "AK" } },
               ],
            },
         },
         secrets: {
            duckdbConnection: {
               attachedDatabases: [
                  null,
                  { s3Connection: { secretAccessKey: "SK" } },
               ],
            },
         },
      });
   });
});

describe("settings and secrets beside config", () => {
   let close: () => Promise<void>;
   let db: CatalogDriver;
   let repo: ResourceRepository;
   let envId: string;

   beforeEach(async () => {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      const catalog = await openSpecCatalog();
      close = catalog.close;
      db = catalog.db;
      repo = createDuckDBRepository(db);
      envId = (await repo.createEnvironment({ name: "env", path: "/tmp/env" }))
         .id;
   });

   afterEach(async () => {
      await close().catch(() => undefined);
   });

   const row = (id: string) =>
      db.get<{ settings: unknown; secret_ref: string | null }>(
         "SELECT settings, secret_ref FROM connections WHERE id = ?",
         [id],
      );
   const parsed = (v: unknown) => (typeof v === "string" ? JSON.parse(v) : v);
   const secretCount = async () =>
      Number(
         (await db.get<{ n: unknown }>("SELECT count(*) AS n FROM secrets"))!.n,
      );

   it("writes a connection's settings without its password, and the password as its secret, keeping config whole", async () => {
      const created = await repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: warehouse("hunter2"),
      });
      const stored = await row(created.id);
      expect(JSON.stringify(parsed(stored!.settings))).not.toContain("hunter2");
      const secret = await db.get<{ ciphertext: string }>(
         "SELECT ciphertext FROM secrets WHERE ref = ?",
         [stored!.secret_ref],
      );
      expect(JSON.parse(secret!.ciphertext)).toEqual({
         postgresConnection: { password: "hunter2" },
      });
      // What this release and the one before read.
      expect(
         (await repo.getConnectionById(created.id))!.config.postgresConnection,
      ).toMatchObject({ password: "hunter2" });
   });

   it("drops the secret when an update takes the password away", async () => {
      const created = await repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: warehouse("hunter2"),
      });
      await repo.updateConnection(created.id, { config: warehouse() });
      expect((await row(created.id))!.secret_ref).toBeNull();
      expect(await secretCount()).toBe(0);
   });

   it("leaves no secret behind whatever deletes its row", async () => {
      const make = async (name: string) =>
         (
            await repo.createConnection({
               environmentId: envId,
               name,
               type: "postgres",
               config: { ...warehouse("p"), name },
            })
         ).id;
      const one = await make("one");
      await repo.deleteConnection(one);
      const [two, three] = [await make("two"), await make("three")];
      await repo.deleteConnections([two, three]);
      await make("four");
      await repo.applyEnvironmentChange(envId, {
         connections: [],
      });
      await repo.upsertStorageDestination({
         environmentId: envId,
         name: "lake",
         type: "ducklake",
         config: { ducklakeConnection: { catalog: { password: "p" } } },
      });
      await make("five");
      expect(await secretCount()).toBe(2);
      await repo.deleteEnvironment(envId);
      expect(await secretCount()).toBe(0);
   });

   it("keeps no secret for a row that is gone by the time its settings are written", async () => {
      const err = await db
         .transaction((tx) =>
            writeSettings(
               tx,
               "connections",
               "no-such-row",
               warehouse("hunter2"),
               new Date().toISOString(),
            ),
         )
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(Error);
      expect(await secretCount()).toBe(0);
   });

   it("removes, at open, the secret of a row the release before deleted alone", async () => {
      const created = await repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: warehouse("hunter2"),
      });
      // As that release deletes: the row, and nothing it does not know of.
      await db.run("DELETE FROM connections WHERE id = ?", [created.id]);
      expect(await secretCount()).toBe(1);
      await sweepOrphanSecrets(db);
      expect(await secretCount()).toBe(0);
   });

   it("leaves a secret of a kind it does not own alone, as one a later release adds", async () => {
      const now = new Date().toISOString();
      await db.run(
         "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, ?, NULL, ?, ?)",
         ["package_sources/p1", "{}", now, now],
      );
      // An underscore that LIKE would read as any character.
      await db.run(
         "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, ?, NULL, ?, ?)",
         ["storageXdestinations/x", "{}", now, now],
      );
      await sweepOrphanSecrets(db);
      expect(
         (
            await db.all<{ ref: string }>(
               "SELECT ref FROM secrets ORDER BY ref",
            )
         ).map((r) => r.ref),
      ).toEqual(["package_sources/p1", "storageXdestinations/x"]);
   });

   it("writes settings and a secret for a list an environment request writes", async () => {
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "w", type: "postgres", config: warehouse("hunter2") },
         ],
      });
      const [conn] = await repo.listConnections(envId);
      expect(
         JSON.stringify(parsed((await row(conn.id))!.settings)),
      ).not.toContain("hunter2");
      expect(await secretCount()).toBe(1);
   });
});
