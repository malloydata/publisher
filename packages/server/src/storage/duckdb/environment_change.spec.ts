// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { CatalogDriver } from "../catalog_driver";
import type {
   CredentialInput,
   ResourceRepository,
   SyncInput,
} from "../DatabaseInterface";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { createDuckDBRepository } from "./DuckDBRepository";

const sync = (name: string, secret = "s1-secret"): SyncInput => ({
   name,
   source: "builtin:twilio",
   package: "shop",
   settings: {},
   secrets: { account_sid: secret },
});

const credential = (name: string, token = "s1-secret"): CredentialInput => ({
   name,
   settings: {
      hosts: ["api.example.com"],
      methods: ["GET"],
      auth: { type: "bearer" },
   },
   secrets: { token },
});

const pg = (name: string, host: string) => ({
   name,
   type: "postgres",
   config: { name, type: "postgres", postgresConnection: { host } },
});

describe("applyEnvironmentChange: one request's change, and nothing else", () => {
   let close: () => Promise<void>;
   let repo: ResourceRepository;
   let db: CatalogDriver;
   let envId: string;

   beforeEach(async () => {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      const catalog = await openSpecCatalog();
      close = catalog.close;
      db = catalog.db;
      repo = createDuckDBRepository(catalog.db);
      envId = (await repo.createEnvironment({ name: "env", path: "/tmp/env" }))
         .id;
      for (const c of [pg("keep", "k"), pg("change", "old"), pg("drop", "d")]) {
         await repo.createConnection({
            environmentId: envId,
            name: c.name,
            type: "postgres",
            config: c.config,
         });
      }
   });

   afterEach(async () => {
      await close().catch(() => undefined);
   });

   async function rows() {
      return (await repo.listConnections(envId))
         .map((c) => ({
            name: c.name,
            host: (c.config.postgresConnection as { host: string }).host,
            revision: c.revision,
         }))
         .sort((a, b) => a.name.localeCompare(b.name));
   }

   it("a readme alone writes the description, and no connection", async () => {
      const before = await rows();
      await repo.applyEnvironmentChange(envId, { description: "hello" });
      const env = await repo.getEnvironmentById(envId);
      expect([env?.description, env?.revision]).toEqual(["hello", 2]);
      expect(await rows()).toEqual(before);
   });

   it("moves no revision for a readme that did not change, nor for an empty readme where there was none", async () => {
      const before = (await repo.getEnvironmentById(envId))!.revision;
      await repo.applyEnvironmentChange(envId, { description: "" });
      expect((await repo.getEnvironmentById(envId))!.revision).toBe(before);
      await repo.applyEnvironmentChange(envId, { description: "hello" });
      const changed = (await repo.getEnvironmentById(envId))!.revision;
      expect(changed).toBe(before + 1);
      await repo.applyEnvironmentChange(envId, { description: "hello" });
      expect((await repo.getEnvironmentById(envId))!.revision).toBe(changed);
   });

   it("a list is its desired state: changed rows update, unchanged ones stay as they are, new ones insert, unlisted ones go", async () => {
      await repo.applyEnvironmentChange(envId, {
         connections: [pg("keep", "k"), pg("change", "new"), pg("add", "a")],
      });
      expect(await rows()).toEqual([
         { name: "add", host: "a", revision: 1 },
         { name: "change", host: "new", revision: 2 },
         { name: "keep", host: "k", revision: 1 },
      ]);
      // A list carrying no connections leaves the environment's own row alone.
      expect((await repo.getEnvironmentById(envId))?.revision).toBe(1);
   });

   it("leaves a list the request did not carry alone", async () => {
      await repo.upsertStorageDestination({
         environmentId: envId,
         name: "lake",
         type: "ducklake",
         config: { a: 1 },
      });
      await repo.applyEnvironmentChange(envId, {
         connections: [pg("keep", "k")],
      });
      expect(
         (await repo.listStorageDestinations(envId)).map((d) => d.name),
      ).toEqual(["lake"]);
   });

   it("a list known to be partial writes its entries and deletes nothing", async () => {
      await repo.applyEnvironmentChange(envId, {
         connections: [pg("change", "new")],
         prune: { connections: false },
      });
      expect((await rows()).map((r) => [r.name, r.host])).toEqual([
         ["change", "new"],
         ["drop", "d"],
         ["keep", "k"],
      ]);
   });

   it("ensurePackage writes a package's row once and never over one, a versioned package's included", async () => {
      await repo.ensurePackage(envId, "loose");
      await repo.ensurePackage(envId, "loose");
      expect(
         (await repo.listPackages(envId)).map((p) => p.name).sort(),
      ).toEqual(["loose"]);
      await repo.commitPublish(
         {
            versionId: "1.0.0",
            environmentId: envId,
            packageName: "versioned",
            dirName: "1.0.0",
            contentHash: "h",
            sourceLocation: "/tmp/v",
            manifestPath: null,
            description: null,
         },
         () => true,
         { createPackage: true, packageDescription: "set by a request" },
      );
      const before = await repo.getPackageByName(envId, "versioned");
      await repo.ensurePackage(envId, "versioned");
      const after = await repo.getPackageByName(envId, "versioned");
      expect([
         after?.description,
         after?.latestVersion,
         after?.revision,
      ]).toEqual([before?.description, "1.0.0", before?.revision]);
   });

   it("moves no revision for a resend that orders the same settings' keys differently", async () => {
      const [before] = (await repo.listConnections(envId)).filter(
         (c) => c.name === "keep",
      );
      await repo.applyEnvironmentChange(envId, {
         connections: [
            {
               name: "keep",
               type: "postgres",
               config: {
                  postgresConnection: { host: "k" },
                  type: "postgres",
                  name: "keep",
               },
            },
            pg("change", "old"),
            pg("drop", "d"),
         ],
      });
      const [after] = (await repo.listConnections(envId)).filter(
         (c) => c.name === "keep",
      );
      expect(after.revision).toBe(before.revision);
   });

   it("writes none of it when the destination list, the last part, fails", async () => {
      await repo.upsertStorageDestination({
         environmentId: envId,
         name: "lake",
         type: "ducklake",
         config: { a: 1 },
      });
      const before = await rows();
      const destinationsBefore = await repo.listStorageDestinations(envId);
      const err = await repo
         .applyEnvironmentChange(envId, {
            description: "never",
            connections: [pg("keep", "k"), pg("change", "edited")],
            storageDestinations: [
               // config is NOT NULL: this insert fails after the rest wrote.
               { name: "broken", type: "ducklake", config: undefined as never },
            ],
         })
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(Error);
      expect(await rows()).toEqual(before);
      const env = await repo.getEnvironmentById(envId);
      expect([env?.description ?? null, env?.revision]).toEqual([null, 1]);
      expect(
         (await repo.listStorageDestinations(envId)).map((d) => [
            d.name,
            d.revision,
         ]),
      ).toEqual(destinationsBefore.map((d) => [d.name, d.revision]));
   });

   it("writes all of it or none of it", async () => {
      const before = await rows();
      const err = await repo
         .applyEnvironmentChange(envId, {
            description: "never",
            connections: [
               pg("keep", "k"),
               // config is NOT NULL: this insert fails after the deletes.
               { name: "broken", type: "postgres", config: undefined as never },
            ],
         })
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(Error);
      expect(await rows()).toEqual(before);
      expect((await repo.getEnvironmentById(envId))?.description).toBeFalsy();
   });

   describe("its syncs step", () => {
      it("commits with the connections: the syncs decided from what the transaction read, and the connections as listed", async () => {
         await repo.updateSyncs("env", () => [sync("a"), sync("b")]);
         let read: string[] = [];
         await repo.applyEnvironmentChange(envId, {
            connections: [pg("keep", "k"), pg("added", "a")],
            syncs: (current) => {
               read = current.map((s) => s.name);
               return [sync("a", "rotated-secret"), sync("c")];
            },
         });
         expect(read).toEqual(["a", "b"]);
         expect((await rows()).map((r) => r.name)).toEqual(["added", "keep"]);
         const written = await repo.listSyncs(envId);
         expect(written.map((s) => [s.name, s.secrets])).toEqual([
            ["a", { account_sid: "rotated-secret" }],
            ["c", { account_sid: "s1-secret" }],
         ]);
      });

      it("alone writes only the syncs", async () => {
         const before = await rows();
         await repo.applyEnvironmentChange(envId, { syncs: () => [sync("a")] });
         expect(await rows()).toEqual(before);
         expect((await repo.listSyncs(envId)).map((s) => s.name)).toEqual([
            "a",
         ]);
      });

      it("a syncs step that throws leaves the connections, the destinations, the readme and the syncs as they were", async () => {
         await repo.updateSyncs("env", () => [sync("a")]);
         const before = await rows();
         const syncsBefore = await repo.listSyncs(envId);
         const err = await repo
            .applyEnvironmentChange(envId, {
               description: "never",
               connections: [pg("keep", "k"), pg("change", "edited")],
               syncs: () => {
                  throw new Error("injected");
               },
            })
            .catch((e: unknown) => e);
         expect((err as Error).message).toBe("injected");
         expect(await rows()).toEqual(before);
         expect(
            (await repo.getEnvironmentById(envId))?.description,
         ).toBeFalsy();
         expect(await repo.listSyncs(envId)).toEqual(syncsBefore);
      });

      it("a syncs step whose write fails after its secrets are written undoes the connections and the secrets", async () => {
         const before = await rows();
         const err = await repo
            .applyEnvironmentChange(envId, {
               connections: [pg("keep", "k"), pg("change", "edited")],
               // settings is NOT NULL: the insert fails after the secret wrote.
               syncs: () => [{ ...sync("a"), settings: undefined as never }],
            })
            .catch((e: unknown) => e);
         expect(err).toBeInstanceOf(Error);
         expect(await rows()).toEqual(before);
         expect(await repo.listSyncs(envId)).toEqual([]);
         const secrets = await db.all(
            "SELECT ref FROM secrets WHERE ref LIKE 'syncs/%'",
         );
         expect(secrets).toEqual([]);
      });
   });

   describe("its credentials step", () => {
      it("commits with the connections: the credentials decided from what the transaction read, and the connections as listed", async () => {
         await repo.updateCredentials("env", () => [
            credential("a"),
            credential("b"),
         ]);
         let read: string[] = [];
         await repo.applyEnvironmentChange(envId, {
            connections: [pg("keep", "k"), pg("added", "a")],
            credentials: (current) => {
               read = current.map((s) => s.name);
               return [credential("a", "rotated-secret"), credential("c")];
            },
         });
         expect(read).toEqual(["a", "b"]);
         expect((await rows()).map((r) => r.name)).toEqual(["added", "keep"]);
         const written = await repo.listCredentials(envId);
         expect(written.map((s) => [s.name, s.secrets])).toEqual([
            ["a", { token: "rotated-secret" }],
            ["c", { token: "s1-secret" }],
         ]);
      });

      it("alone writes only the credentials", async () => {
         const before = await rows();
         await repo.applyEnvironmentChange(envId, {
            credentials: () => [credential("a")],
         });
         expect(await rows()).toEqual(before);
         expect((await repo.listCredentials(envId)).map((s) => s.name)).toEqual(
            ["a"],
         );
      });

      it("a credentials step that throws leaves the connections, the destinations, the readme and the credentials as they were", async () => {
         await repo.updateCredentials("env", () => [credential("a")]);
         const before = await rows();
         const credentialsBefore = await repo.listCredentials(envId);
         const err = await repo
            .applyEnvironmentChange(envId, {
               description: "never",
               connections: [pg("keep", "k"), pg("change", "edited")],
               credentials: () => {
                  throw new Error("injected");
               },
            })
            .catch((e: unknown) => e);
         expect((err as Error).message).toBe("injected");
         expect(await rows()).toEqual(before);
         expect(
            (await repo.getEnvironmentById(envId))?.description,
         ).toBeFalsy();
         expect(await repo.listCredentials(envId)).toEqual(credentialsBefore);
      });

      it("a credentials step whose write fails after its secrets are written undoes the connections and the secrets", async () => {
         const before = await rows();
         const err = await repo
            .applyEnvironmentChange(envId, {
               connections: [pg("keep", "k"), pg("change", "edited")],
               // settings is NOT NULL: the insert fails after the secret wrote.
               credentials: () => [
                  { ...credential("a"), settings: undefined as never },
               ],
            })
            .catch((e: unknown) => e);
         expect(err).toBeInstanceOf(Error);
         expect(await rows()).toEqual(before);
         expect(await repo.listCredentials(envId)).toEqual([]);
         const secrets = await db.all(
            "SELECT ref FROM secrets WHERE ref LIKE 'credentials/%'",
         );
         expect(secrets).toEqual([]);
      });
   });
});
