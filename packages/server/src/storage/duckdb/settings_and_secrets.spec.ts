// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, step 3: connections' and destinations' storage-owned
// settings beside their config, and their secrets split out.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import {
   joinSettings,
   splitSettings,
   sweepOrphanSecrets,
   writeSettings,
} from "../secrets";
import { unreadableSecretField } from "../sealed_values";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { createDuckDBRepository } from "./DuckDBRepository";
import { initializeSchema } from "./schema";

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

describe("joinSettings", () => {
   it("puts back what splitSettings split, without the entry's own columns", () => {
      const entries: Record<string, unknown>[] = [
         warehouse("hunter2"),
         warehouse(),
         {
            name: "lake",
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [
                  { name: "local", type: "duckdb" },
                  {
                     name: "lake",
                     s3Connection: { accessKeyId: "AK", secretAccessKey: "SK" },
                  },
                  null,
               ],
            },
         },
         {
            ducklakeConnection: {
               catalog: { postgresConnection: { password: "p", port: 5 } },
               storage: { gcsConnection: { keyFileContents: "{}" } },
            },
         },
         // Secret-named keys holding an object, an array and null; arrays
         // of arrays; objects holding only secrets; empty ones.
         {
            password: { a: 1 },
            nested: { token: [1, { b: 2 }], secretAccessKey: null, empty: {} },
            grid: [
               [{ password: "x", host: "h" }, []],
               [null, { k: 1 }],
            ],
            onlySecrets: { password: "y" },
            list: [],
         },
      ];
      for (const entry of entries) {
         const { name: _n, type: _t, resource: _r, ...stored } = entry;
         const { settings, secrets } = splitSettings(entry);
         expect(joinSettings(settings, secrets)).toEqual(stored);
      }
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

   it("stores nothing of a secretFields a request sends, and names what its own secret holds", async () => {
      const sent = { note: "sent-note", token: "sent-token" };
      for (const password of [undefined, "hunter2"]) {
         const created = await repo.createConnection({
            environmentId: envId,
            name: password ?? "none",
            type: "postgres",
            config: { ...warehouse(password), secretFields: sent },
         });
         const stored = parsed((await row(created.id))!.settings);
         expect(stored.secretFields).toEqual(
            password ? { postgresConnection: { password: true } } : undefined,
         );
         const kept = JSON.stringify([
            stored,
            await db.all("SELECT ciphertext FROM secrets"),
            await repo.getConnectionById(created.id),
         ]);
         expect(kept).not.toContain("sent-");
      }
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

   it("logs that an update replaces a row it could not settle, once and only then", async () => {
      const created = await repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: warehouse("hunter2"),
      });
      const warned = spyOn(logger, "warn").mockImplementation(() => logger);
      const replaced = () =>
         warned.mock.calls.filter(([message]) =>
            String(message).includes("is replaced by an update"),
         ).length;
      try {
         await repo.updateConnection(created.id, { config: warehouse("a") });
         expect(replaced()).toBe(0);
         await db.run("UPDATE connections SET config = ? WHERE id = ?", [
            '{"left":true}',
            created.id,
         ]);
         await repo.updateConnection(created.id, { config: warehouse("b") });
         expect(replaced()).toBe(1);
      } finally {
         warned.mockRestore();
      }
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

   const configOf = async (table: string, id: string) =>
      parsed(
         (await db.get<{ config: unknown }>(
            `SELECT config FROM ${table} WHERE id = ?`,
            [id],
         ))!.config,
      ) as Record<string, unknown>;

   it("reads an entry from its settings and secret, never from config", async () => {
      const created = await repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: warehouse("hunter2"),
      });
      const dest = await repo.upsertStorageDestination({
         environmentId: envId,
         name: "lake",
         type: "ducklake",
         config: { ducklakeConnection: { catalog: { password: "p" } } },
      });
      // A config no reader of this release looks at any more.
      await db.run("UPDATE connections SET config = '{}'");
      await db.run("UPDATE storage_destinations SET config = '{}'");
      // With its name and type, the row's columns, as a partial update
      // merges over it; without `resource`, which the store does not keep.
      const { resource: _r, ...entry } = warehouse("hunter2");
      expect((await repo.getConnectionById(created.id))!.config).toEqual(entry);
      expect((await repo.getConnectionByName(envId, "w"))!.config).toEqual(
         entry,
      );
      expect((await repo.listConnections(envId))[0].config).toEqual(entry);
      expect(
         (await repo.getStorageDestinationByName(envId, "lake"))!.config,
      ).toEqual({
         name: "lake",
         type: "ducklake",
         ducklakeConnection: { catalog: { password: "p" } },
      });
      expect((await repo.listStorageDestinations(envId))[0].id).toBe(dest.id);
   });

   it("writes the entry once: config is {} whoever writes the row", async () => {
      const created = await repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: warehouse("hunter2"),
      });
      expect(await configOf("connections", created.id)).toEqual({});
      await repo.updateConnection(created.id, { config: warehouse("s3cret") });
      expect(await configOf("connections", created.id)).toEqual({});
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "w", type: "postgres", config: warehouse("rotated") },
            { name: "v", type: "postgres", config: warehouse("new") },
         ],
         storageDestinations: [
            {
               name: "lake",
               type: "ducklake",
               config: { ducklakeConnection: { catalog: { password: "p" } } },
            },
         ],
      });
      for (const { id } of await repo.listConnections(envId)) {
         expect(await configOf("connections", id)).toEqual({});
      }
      const [dest] = await repo.listStorageDestinations(envId);
      expect(await configOf("storage_destinations", dest.id)).toEqual({});
   });

   it("rebuilds, at open, the settings and secret of a row stored before the split", async () => {
      const now = new Date().toISOString();
      // As a store from before migration 0028 holds them: config alone.
      await db.run(
         "INSERT INTO connections (id, environment_id, name, type, config, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
         [
            "c1",
            envId,
            "w",
            "postgres",
            JSON.stringify(warehouse("hunter2")),
            now,
            now,
         ],
      );
      await db.run(
         "INSERT INTO storage_destinations (id, environment_id, name, type, config, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
         [
            "d1",
            envId,
            "lake",
            "ducklake",
            JSON.stringify({
               ducklakeConnection: { catalog: { password: "p" } },
            }),
            now,
            now,
         ],
      );
      // The open's schema step settles the rows, after the migrations.
      await initializeSchema(db);
      expect(
         (await repo.getConnectionById("c1"))!.config.postgresConnection,
      ).toMatchObject({ password: "hunter2" });
      expect(
         (await repo.getStorageDestinationByName(envId, "lake"))!.config,
      ).toMatchObject({ ducklakeConnection: { catalog: { password: "p" } } });
      expect(JSON.stringify(parsed((await row("c1"))!.settings))).not.toContain(
         "hunter2",
      );
   });

   it("answers a row whose secret is gone with a mark at its field, and a resend repairs it", async () => {
      const created = await repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: warehouse("hunter2"),
      });
      await db.run("DELETE FROM secrets");
      expect(
         unreadableSecretField(
            (await repo.getConnectionById(created.id))!.config,
         ),
      ).toBe("postgresConnection.password");
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "w", type: "postgres", config: warehouse("hunter2") },
         ],
      });
      expect(
         (await repo.getConnectionById(created.id))!.config.postgresConnection,
      ).toMatchObject({ password: "hunter2" });
   });

   it("moves no revision for a resend that differs only in what the store does not keep", async () => {
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "w", type: "postgres", config: warehouse("hunter2") },
         ],
      });
      const before = (await repo.listConnections(envId))[0].revision;
      await repo.applyEnvironmentChange(envId, {
         connections: [
            {
               name: "w",
               type: "postgres",
               config: {
                  ...warehouse("hunter2"),
                  withheldFields: ["password"],
               },
            },
         ],
      });
      expect((await repo.listConnections(envId))[0].revision).toBe(before);
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "w", type: "postgres", config: warehouse("rotated") },
         ],
      });
      const after = (await repo.listConnections(envId))[0];
      expect(after.revision).toBe(before + 1);
      expect(after.config.postgresConnection).toMatchObject({
         password: "rotated",
      });
   });

   it("rewrites only the row it cannot read, moving no other row's revision", async () => {
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "a", type: "postgres", config: warehouse("pa") },
            { name: "b", type: "postgres", config: warehouse("pb") },
         ],
      });
      const before = new Map(
         (await repo.listConnections(envId)).map((c) => [c.name, c]),
      );
      await db.run("DELETE FROM secrets WHERE ref = ?", [
         (await row(before.get("a")!.id))!.secret_ref,
      ]);
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "a", type: "postgres", config: warehouse("pa") },
            { name: "b", type: "postgres", config: warehouse("pb") },
         ],
      });
      const after = new Map(
         (await repo.listConnections(envId)).map((c) => [c.name, c]),
      );
      expect(after.get("a")!.revision).toBe(before.get("a")!.revision + 1);
      expect(after.get("b")!.revision).toBe(before.get("b")!.revision);
   });

   it("reads an entry with its type, so a partial update merged over it keeps it", async () => {
      const created = await repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: { postgresConnection: { host: "h", password: "p" } },
      });
      const read = (await repo.getConnectionById(created.id))!;
      const merged: Record<string, unknown> = {
         ...read.config,
         postgresConnection: { host: "h2" },
      };
      expect(merged).toEqual({
         name: "w",
         type: "postgres",
         postgresConnection: { host: "h2" },
      });
   });

   it("opens past a row whose config is not an object, leaving only that row unreadable", async () => {
      const now = new Date().toISOString();
      for (const [id, name, config] of [
         ["bad-null", "a", "null"],
         ["bad-array", "b", "[1]"],
         ["good", "c", JSON.stringify(warehouse("hunter2"))],
      ]) {
         await db.run(
            "INSERT INTO connections (id, environment_id, name, type, config, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            [id, envId, name, "postgres", config, now, now],
         );
      }
      await initializeSchema(db);
      expect(
         (await repo.getConnectionById("good"))!.config.postgresConnection,
      ).toMatchObject({ password: "hunter2" });
      for (const id of ["bad-null", "bad-array"]) {
         expect(
            unreadableSecretField((await repo.getConnectionById(id))!.config),
         ).toBe("postgresConnection.secrets");
      }
   });
});
