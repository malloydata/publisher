// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { randomBytes } from "node:crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Client } from "pg";
import { logger } from "../logger";
import { installSettings } from "../test_helpers/settings_env";
import { SPEC_BACKEND } from "../test_helpers/spec_catalog";
import { makeKeyring, sealSecretRow } from "./secret_cipher";
import { looksSealed } from "./sealed_values";
import { resealSecrets } from "./secrets";
import { StorageManager } from "./StorageManager";

/**
 * A start of the server warns of each connection and storage destination whose
 * `config` (all that 0.26.1 and earlier write) says something else than the
 * entry in use. Opened through StorageManager, as the server opens its store,
 * on this run's backend (PUBLISHER_TEST_CATALOG).
 */

const SECRET = "hunter2-very-secret";
const OTHER_SECRET = "correct-horse-battery";
const KEY = randomBytes(32).toString("hex");

const warehouse = (host: string, password = SECRET) => ({
   name: "w",
   type: "postgres" as const,
   postgresConnection: { host, port: 5432, userName: "u", password },
});
const lake = (bucketUrl: string, password = SECRET) => ({
   name: "lake",
   type: "ducklake",
   ducklakeConnection: {
      catalog: { postgresConnection: { host: "cat.internal", password } },
      storage: { bucketUrl },
   },
});

const warningFor = (kind: string, name: string) =>
   `${kind} "${name}" in environment "env" is stored as two copies that differ, which happens when 0.26.1 or earlier updated it after a rollback. This server uses the copy that 0.26.2 or later wrote, the one its API answers with. 0.32.0 will use the other copy: send this entry again if that is wrong`;
const CONNECTION = warningFor("Connection", "w");
const DESTINATION = warningFor("Storage destination", "lake");

describe("an entry whose config differs from the entry in use", () => {
   let dir: string;
   let postgresUrl: string | undefined;
   let manager: StorageManager | undefined;
   let envId: string;
   let restoreSettings: (() => void) | undefined;
   /** Everything the last start logged, as text. */
   let logged: string;

   const onServer = async (statement: string) => {
      const client = new Client({
         connectionString: process.env.PUBLISHER_TEST_POSTGRES_URL,
      });
      await client.connect();
      try {
         await client.query(statement);
      } finally {
         await client.end();
      }
   };
   let database: string;

   /** Close the store, open it again as a start does, and answer the warnings of differing entries. */
   async function start(key?: string): Promise<string[]> {
      await manager?.close();
      restoreSettings?.();
      restoreSettings = installSettings({
         env: key ? { PUBLISHER_STORE_SECRETS_KEY: key } : {},
      }).restore;
      const spies = (["info", "warn", "error"] as const).map((level) =>
         spyOn(logger, level),
      );
      try {
         manager = new StorageManager({
            type: "duckdb",
            duckdb: { path: path.join(dir, "publisher.db") },
            ...(postgresUrl ? { postgresUrl } : {}),
         });
         await manager.initialize();
         logged = JSON.stringify(spies.map((spy) => spy.mock.calls));
         return spies[1].mock.calls
            .map((call) => String(call[0]))
            .filter((line) => line.includes("two copies that differ"));
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   }

   const db = () => manager!.getCatalogDriver();
   const repo = () => manager!.getRepository();
   /** What 0.26.1 and earlier leave: `config` alone. */
   const writeConfig = (table: string, config: unknown) =>
      db().run(`UPDATE ${table} SET config = ?`, [JSON.stringify(config)]);
   /** The `secrets` rows as a release that seals writes them; nothing else changes. */
   const sealRows = async () => {
      const ring = makeKeyring(KEY, undefined, true);
      for (const row of await db().all<{ ref: string; ciphertext: string }>(
         "SELECT ref, ciphertext FROM secrets",
      )) {
         if (looksSealed(row.ciphertext)) continue;
         const sealed = sealSecretRow(row.ciphertext, row.ref, ring);
         await db().run(
            "UPDATE secrets SET ciphertext = ?, key_id = ? WHERE ref = ?",
            [sealed.ciphertext, sealed.keyId, row.ref],
         );
      }
   };
   /** Every row an entry is stored in, as text. */
   const rows = async () =>
      JSON.stringify(
         [
            await db().all("SELECT * FROM connections"),
            await db().all("SELECT * FROM storage_destinations"),
            await db().all("SELECT * FROM secrets ORDER BY ref"),
         ],
         (_key, value) => (typeof value === "bigint" ? String(value) : value),
      );

   beforeEach(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "entry-copies-"));
      if (SPEC_BACKEND === "postgres") {
         database = `entry_copies_${process.pid}_${Date.now()}`;
         await onServer(`CREATE DATABASE ${database}`);
         const url = new URL(process.env.PUBLISHER_TEST_POSTGRES_URL!);
         url.pathname = `/${database}`;
         postgresUrl = url.toString();
      }
      await start();
      envId = (await repo().createEnvironment({ name: "env", path: "/tmp/e" }))
         .id;
      await repo().createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: {
            ...warehouse("a.internal"),
            attributes: { canStream: true },
         },
      });
      await repo().upsertStorageDestination({
         environmentId: envId,
         name: "lake",
         type: "ducklake",
         config: lake("s3://a"),
      });
   });

   afterEach(async () => {
      await manager?.close();
      manager = undefined;
      restoreSettings?.();
      restoreSettings = undefined;
      if (postgresUrl) {
         await onServer(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`);
      }
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("is named in one warning at each start, with no value, and the store is unchanged", async () => {
      await writeConfig("connections", warehouse("b.internal", OTHER_SECRET));
      await writeConfig("storage_destinations", lake("s3://b"));
      const before = await rows();
      for (let i = 0; i < 2; i++) {
         expect(await start()).toEqual([CONNECTION, DESTINATION]);
         for (const value of [
            SECRET,
            OTHER_SECRET,
            "a.internal",
            "b.internal",
            "cat.internal",
            "s3://",
         ]) {
            expect(logged).not.toContain(value);
         }
         expect(await rows()).toBe(before);
      }
      expect(
         (await repo().getConnectionByName(envId, "w"))!.config
            .postgresConnection,
      ).toMatchObject({ host: "a.internal", password: SECRET });
   });

   it("is warned of when only a secret, or a field one of them lacks, differs", async () => {
      await writeConfig("connections", warehouse("a.internal", OTHER_SECRET));
      expect(await start()).toEqual([CONNECTION]);
      await writeConfig("connections", {
         ...warehouse("a.internal"),
         proxy: { type: "ssh" },
      });
      expect(await start()).toEqual([CONNECTION]);
   });

   it("is not warned of when both copies mean the same", async () => {
      expect(await start()).toEqual([]);
      const { host, port, userName, password } =
         warehouse("a.internal").postgresConnection;
      for (const config of [
         // Keys in another order, and no name or type.
         { postgresConnection: { password, userName, port, host } },
         // What only an API answer holds, and what a server derives.
         {
            ...warehouse("a.internal"),
            resource: "/api/v0/connections/w",
            withheldFields: ["postgresConnection.password"],
            secretFields: { postgresConnection: { password: true } },
            attributes: { canStream: false, canPersist: true },
         },
      ]) {
         await writeConfig("connections", config);
         expect(await start()).toEqual([]);
      }
   });

   it("is not warned of when config holds no entry, or one that cannot be read", async () => {
      for (const config of [{}, "text", ["list"], null]) {
         await writeConfig("connections", config);
         expect(await start()).toEqual([]);
      }
      await writeConfig(
         "connections",
         warehouse("b.internal", "$pubsec$v1$damaged"),
      );
      expect(await start()).toEqual([]);
   });

   it("is compared through encrypted secrets, and is not warned of while no key opens them", async () => {
      const seal = async () => {
         const outcome = await resealSecrets(
            db(),
            makeKeyring(KEY, undefined, true),
         );
         expect(outcome.unreadable).toEqual([]);
         expect(await rows()).not.toContain(SECRET);
      };
      await seal();
      expect(await start(KEY)).toEqual([]);
      await seal();
      expect(await start()).toEqual([]);
      expect(await start(randomBytes(32).toString("hex"))).toEqual([]);
      expect(await start(KEY)).toEqual([]);

      await writeConfig("connections", warehouse("a.internal", OTHER_SECRET));
      await seal();
      expect(await start()).toEqual([]);
      expect(await start(KEY)).toEqual([CONNECTION]);
      expect(logged).not.toContain(OTHER_SECRET);
   });

   it("is not warned of when config only lacks the entry's secrets", async () => {
      for (const password of [undefined, null]) {
         const config = {
            ...warehouse("a.internal"),
            postgresConnection: {
               ...warehouse("a.internal").postgresConnection,
               password,
            },
         };
         await writeConfig("connections", config);
         expect(await start()).toEqual([]);
         await sealRows();
         expect(await start(KEY)).toEqual([]);
      }
      const { password: _taken, ...other } =
         warehouse("b.internal").postgresConnection;
      await writeConfig("connections", { postgresConnection: other });
      expect(await start(KEY)).toEqual([CONNECTION]);
   });

   it("is named on one line, whatever its name holds", async () => {
      const name = 'w"\nerror: forged\u001b[31m\u009b31m\u2028';
      const hostile = await repo().createEnvironment({
         name: "e\nv\u0007",
         path: "/tmp/h",
      });
      await repo().createConnection({
         environmentId: hostile.id,
         name,
         type: "postgres",
         config: { ...warehouse("a.internal"), name },
      });
      await db().run("UPDATE connections SET config = ? WHERE name = ?", [
         JSON.stringify(warehouse("b.internal")),
         name,
      ]);
      const [line, ...others] = await start();
      expect(others).toEqual([]);
      expect(line).toStartWith(
         String.raw`Connection "w\"\nerror: forged\u001b[31m\u009b31m\u2028" in environment "e\nv\u0007" is stored`,
      );
   });

   describe("sent again", () => {
      const sentLists = (host: string, bucketUrl: string) => ({
         connections: [
            {
               name: "w",
               type: "postgres",
               config: {
                  ...warehouse(host),
                  attributes: { canStream: true },
               },
            },
         ],
         storageDestinations: [
            { name: "lake", type: "ducklake", config: lake(bucketUrl) },
         ],
      });
      const inUse = async () => {
         const connection = (await repo().getConnectionByName(envId, "w"))!;
         const destination = (await repo().getStorageDestinationByName(
            envId,
            "lake",
         ))!;
         return {
            revisions: [connection.revision, destination.revision],
            host: (connection.config as ReturnType<typeof warehouse>)
               .postgresConnection.host,
            bucketUrl: (
               destination.config as unknown as ReturnType<typeof lake>
            ).ducklakeConnection.storage.bucketUrl,
         };
      };

      beforeEach(async () => {
         await writeConfig("connections", warehouse("b.internal"));
         await writeConfig("storage_destinations", lake("s3://b"));
         expect(await start()).toEqual([CONNECTION, DESTINATION]);
      });

      it("as it is in use, by an environment update: the warning ends, and the entry and its revision stay", async () => {
         const before = await inUse();
         await repo().applyEnvironmentChange(envId, {
            ...sentLists("a.internal", "s3://a"),
            sent: true,
         });
         expect(await inUse()).toEqual(before);
         expect(await start()).toEqual([]);
         expect(await inUse()).toEqual(before);
      });

      it("as it is in use, while its secret is encrypted: the warning ends, and no secret is written as plaintext", async () => {
         await start(KEY);
         // The other copy without its secret, so any in the store is new.
         const { password: _taken, ...other } =
            warehouse("b.internal").postgresConnection;
         await writeConfig("connections", { postgresConnection: other });
         await writeConfig("storage_destinations", { ducklakeConnection: {} });
         await sealRows();
         await repo().applyEnvironmentChange(envId, {
            ...sentLists("a.internal", "s3://a"),
            sent: true,
         });
         expect(await rows()).not.toContain(SECRET);
         expect(await inUse()).toMatchObject({
            host: "a.internal",
            bucketUrl: "s3://a",
         });
         expect(await start(KEY)).toEqual([]);
         expect(await inUse()).toMatchObject({ host: "a.internal" });
      });

      it("as the other copy, by an environment update: that one is used, and the warning ends", async () => {
         await repo().applyEnvironmentChange(envId, {
            ...sentLists("b.internal", "s3://b"),
            sent: true,
         });
         expect(await start()).toEqual([]);
         expect(await inUse()).toMatchObject({
            host: "b.internal",
            bucketUrl: "s3://b",
         });
      });

      it("by the connection route, even as it is in use: the warning ends", async () => {
         const row = (await repo().getConnectionByName(envId, "w"))!;
         await repo().updateConnection(row.id, {
            config: warehouse("a.internal"),
         });
         expect(await start()).toEqual([DESTINATION]);
      });

      it("but not by the server writing the lists it holds: the warning stays", async () => {
         const before = await rows();
         await repo().applyEnvironmentChange(
            envId,
            sentLists("a.internal", "s3://a"),
         );
         expect(await rows()).toBe(before);
         expect(await start()).toEqual([CONNECTION, DESTINATION]);
      });
   });
});
