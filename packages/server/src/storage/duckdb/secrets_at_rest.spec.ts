// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Connection, destination and sync secrets encrypted at rest under
// store.secretsKey (storage/secret_cipher.ts), on this run's backend
// (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { randomBytes } from "node:crypto";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import {
   nameSecretFields,
   readSecrets,
   rebuildMissingSettings,
   resealSecrets,
   secretRef,
   splitSettings,
} from "../secrets";
import {
   envelopeKeyId,
   keyId,
   makeKeyring,
   open,
   openConfig,
   openConfigLeniently,
   openSecretRow,
   seal,
   SEAL_ON_WRITE,
   sealConfig,
   sealSecretRow,
   SecretKeyError,
} from "../secret_cipher";
import { UNREADABLE_SECRET, unreadableSecretField } from "../sealed_values";
import { BadRequestError, internalErrorToHttpError } from "../../errors";
import { logger } from "../../logger";
import { settings } from "../../settings";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import { installSettings } from "../../test_helpers/settings_env";
import { storedJson } from "./rows";
import { createDuckDBRepository } from "./DuckDBRepository";

const KEY_A = randomBytes(32).toString("hex");
const KEY_B = randomBytes(32).toString("base64");
const KEY_C = randomBytes(32).toString("base64url");
const PASSWORD = "hunter2-very-secret";
const OTHER_PASSWORD = "swordfish-other-secret";
const SA_JSON = '{"type":"service_account","private_key":"-----BEGIN"}';

const idOf = (raw: string) => makeKeyring(raw, undefined).current!.id;

/** The ring of the release that seals, under these keys. */
const sealing = (current?: string, previous?: string) =>
   makeKeyring(current, previous, true);

const AT = { table: "connections", rowId: "row-1", field: ["password"] };
const ROW = { table: "connections", rowId: "row-1" };

const warehouse = (password: string) => ({
   name: "w",
   type: "postgres",
   postgresConnection: { host: "db.internal", userName: "u", password },
});

describe("secret_cipher", () => {
   it("round-trips under each key format, with a fresh IV each time", () => {
      for (const raw of [KEY_A, KEY_B, KEY_C]) {
         const ring = makeKeyring(raw, undefined);
         const a = seal(PASSWORD, ring.current!, AT);
         const b = seal(PASSWORD, ring.current!, AT);
         expect(a).not.toBe(b);
         expect(a).not.toContain(PASSWORD);
         expect(envelopeKeyId(a)).toBe(ring.current!.id);
         expect(open(a, ring, AT, "x")).toBe(PASSWORD);
      }
   });

   it("derives a stable key id that is not the key", () => {
      const ring = makeKeyring(KEY_A, undefined);
      expect(ring.current!.id).toMatch(/^[0-9a-f]{16}$/);
      expect(KEY_A).not.toContain(ring.current!.id);
      expect(keyId(Buffer.from(KEY_A, "hex"))).toBe(ring.current!.id);
   });

   it("reads a value that is not an envelope as plaintext", () => {
      const ring = makeKeyring(KEY_A, undefined);
      expect(open(PASSWORD, ring, AT, "x")).toBe(PASSWORD);
      // One that claims to be an envelope never is: damaged, or a format
      // this release does not read, it is refused, not sent as a password.
      for (const claimed of ["$pubsec$v2$abc", "$pubsec$v1$damaged"]) {
         expect(() => open(claimed, ring, AT, "x")).toThrow(SecretKeyError);
      }
   });

   it("binds a value to its table, row and field: moved anywhere else, it does not decrypt", () => {
      const ring = makeKeyring(KEY_A, undefined);
      const sealed = seal(PASSWORD, ring.current!, AT);
      for (const elsewhere of [
         { ...AT, rowId: "row-2" },
         { ...AT, field: ["postgresConnection", "password"] },
         { ...AT, table: "storage_destinations" },
      ]) {
         expect(() => open(sealed, ring, elsewhere, "w")).toThrow(
            /could not be decrypted/,
         );
      }
      expect(open(sealed, ring, AT, "w")).toBe(PASSWORD);
   });

   it("tells a key that holds a dot from the nested field it reads like", () => {
      const ring = sealing(KEY_A);
      const nested = sealConfig(warehouse(PASSWORD), ROW, ring)
         .postgresConnection as { password: string };
      const field = "postgresConnection.password";
      const moved = { name: "w", [field]: nested.password };
      expect(() => openConfig(moved, ROW, "w", ring)).toThrow(
         /could not be decrypted/,
      );
      // An index is not a key spelled like one, either.
      const listed = sealConfig({ a: [{ password: "p" }] }, ROW, ring) as {
         a: { password: string }[];
      };
      for (const elsewhere of [
         { a: { "0": listed.a[0] } },
         { "a[0]": listed.a[0] },
      ]) {
         expect(() => openConfig(elsewhere, ROW, "w", ring)).toThrow(
            /could not be decrypted/,
         );
      }
      expect(openConfig(listed, ROW, "w", ring)).toEqual({
         a: [{ password: "p" }],
      });
   });

   // Written once by this release's seal() under a made-up key (the bytes 0 to
   // 31). A release that seals must write what these pin, or a rollback to this
   // one cannot read it: never regenerate them, add a new envelope version.
   it("opens the envelopes the v1 format was fixed with", () => {
      const ring = makeKeyring(
         Buffer.from(Array.from({ length: 32 }, (_, i) => i)).toString("hex"),
         undefined,
      );
      expect(ring.current!.id).toBe("135ee5ed12272169");
      const config = (password: string) => ({
         duckdbConnection: {
            attachedDatabases: [
               { name: "a" },
               { name: "b", postgresConnection: { password } },
            ],
         },
      });
      expect(
         openConfig(
            config(
               "$pubsec$v1$135ee5ed12272169$4ZEVK99GBBUOCEo7$6tSBP28srm6c$FHKaLfouJSgS297LDzKdsg",
            ),
            ROW,
            "w",
            ring,
         ),
      ).toEqual(config("made-up"));
      expect(
         openSecretRow(
            {
               ref: "connections/row-1",
               ciphertext:
                  "$pubsec$v1$135ee5ed12272169$Dyx8B96noKXavbI-$SqfPTfNCLrQFpgukWwUFwzDxGNL6zTSRwru-2sqVFr7Tf2nG4j0S8uotWOXT$1kbza0vMPkRVU4luM_TSig",
               key_id: "135ee5ed12272169",
            },
            ring,
         ),
      ).toBe('{"postgresConnection":{"password":"made-up"}}');
   });

   it("writes plaintext in this release, even with a key, and seals once sealing is on", () => {
      expect(SEAL_ON_WRITE).toBe(false);
      const ring = makeKeyring(KEY_A, undefined);
      expect(sealConfig(warehouse(PASSWORD), ROW, ring)).toEqual(
         warehouse(PASSWORD),
      );
      expect(sealSecretRow("{}", "connections/x", ring)).toEqual({
         ciphertext: "{}",
         keyId: null,
      });
      expect(
         JSON.stringify(sealConfig(warehouse(PASSWORD), ROW, sealing(KEY_A))),
      ).not.toContain(PASSWORD);
   });

   it("seals every secret-named value of a config, at any depth and of any type, and opens it back", () => {
      const ring = sealing(KEY_A);
      const config = {
         bigqueryConnection: { projectId: "p", serviceAccountKeyJson: SA_JSON },
         duckdbConnection: {
            attachedDatabases: [
               { name: "x" },
               {
                  s3Connection: {
                     accessKeyId: "AK",
                     secretAccessKey: "SK-VALUE",
                  },
               },
            ],
         },
         secrets: { apiKey: "api-key-value", n: 3 },
         sshProxy: { privateKey: "PEM-VALUE", privateKeyPass: null },
      };
      const sealed = sealConfig(config, ROW, ring);
      const text = JSON.stringify(sealed);
      for (const secret of [
         "service_account",
         "SK-VALUE",
         "PEM-VALUE",
         "api-key-value",
      ]) {
         expect(text).not.toContain(secret);
      }
      expect(text).toContain('"accessKeyId":"AK"');
      expect(text).toContain('"projectId":"p"');
      expect(openConfig(sealed, ROW, "c", ring)).toEqual(config);
      // Sealing an envelope again opens it first: never sealed twice.
      expect(openConfig(sealConfig(sealed, ROW, ring), ROW, "c", ring)).toEqual(
         config,
      );
      // Two values of one row are bound to their own fields: swapped, neither opens.
      const db = sealed.duckdbConnection as {
         attachedDatabases: { s3Connection?: { secretAccessKey: string } }[];
      };
      const swapped = {
         ...sealed,
         sshProxy: {
            ...(sealed.sshProxy as object),
            privateKey: db.attachedDatabases[1].s3Connection!.secretAccessKey,
         },
      };
      expect(() => openConfig(swapped, ROW, "c", ring)).toThrow(
         /could not be decrypted/,
      );
   });

   it("re-seals a value sealed under another key, never twice", () => {
      const old = sealing(KEY_B);
      const both = sealing(KEY_A, KEY_B);
      const resealed = sealConfig(
         sealConfig(warehouse(PASSWORD), ROW, old),
         ROW,
         both,
      );
      const password = (resealed.postgresConnection as { password: string })
         .password;
      expect(envelopeKeyId(password)).toBe(idOf(KEY_A));
      expect(
         openConfig(resealed, ROW, "c", makeKeyring(KEY_A, undefined)),
      ).toEqual(warehouse(PASSWORD));
   });

   it("refuses a wrong key with an error naming the setting and the key id, never the value", () => {
      const sealed = seal(PASSWORD, makeKeyring(KEY_A, undefined).current!, AT);
      for (const ring of [
         makeKeyring(KEY_B, undefined),
         makeKeyring(undefined, undefined),
      ]) {
         let error: unknown;
         try {
            open(sealed, ring, AT, "connection w");
         } catch (e) {
            error = e;
         }
         expect(error).toBeInstanceOf(SecretKeyError);
         const message = (error as Error).message;
         expect(message).toContain("store.secretsKey");
         expect(message).toContain(idOf(KEY_A));
         expect(message).not.toContain(PASSWORD);
         expect(message).not.toContain(KEY_A);
      }
      // A damaged envelope under the right key id is refused too.
      const ring = makeKeyring(KEY_A, undefined);
      const damaged = sealed.replace(
         /\$([A-Za-z0-9_-])([A-Za-z0-9_-]*)$/,
         (_m, c, rest) => `$${c === "A" ? "B" : "A"}${rest}`,
      );
      expect(() => open(damaged, ring, AT, "w")).toThrow(
         /could not be decrypted/,
      );
   });

   it("reads leniently: a value no key opens stays its envelope, named by field", () => {
      const sealed = seal(
         JSON.stringify(PASSWORD),
         makeKeyring(KEY_A, undefined).current!,
         { ...ROW, field: ["postgresConnection", "password"] },
      );
      const config = warehouse(sealed);
      const read = openConfigLeniently(
         config,
         ROW,
         "connection w",
         makeKeyring(KEY_B, undefined),
      );
      expect(read.config).toEqual(config);
      expect(read.unreadable.map((u) => u.field)).toEqual([
         "postgresConnection.password",
      ]);
      expect(unreadableSecretField(read.config)).toBe(
         "postgresConnection.password",
      );
      expect(unreadableSecretField(warehouse(PASSWORD))).toBeUndefined();
      expect(
         openConfigLeniently(config, ROW, "w", makeKeyring(KEY_A, undefined))
            .config,
      ).toEqual(warehouse(PASSWORD));
   });

   it("opens a sealed value under any field name, so a later release may seal more fields", () => {
      const ring = makeKeyring(KEY_A, undefined);
      const field = "postgresConnection.userName";
      const config = {
         ...warehouse(PASSWORD),
         postgresConnection: {
            host: "db.internal",
            password: PASSWORD,
            userName: seal(JSON.stringify("u"), ring.current!, {
               ...ROW,
               field: field.split("."),
            }),
         },
      };
      expect(openConfig(config, ROW, "w", ring).postgresConnection).toEqual({
         host: "db.internal",
         password: PASSWORD,
         userName: "u",
      });
      const wrong = makeKeyring(KEY_B, undefined);
      const read = openConfigLeniently(config, ROW, "w", wrong);
      expect(read.unreadable.map((u) => u.field)).toEqual([field]);
      expect(unreadableSecretField(read.config)).toBe(field);
      // A damaged envelope in a config is unreadable too, never plaintext.
      const damaged = openConfigLeniently(
         warehouse("$pubsec$v1$damaged"),
         ROW,
         "w",
         ring,
      );
      expect(damaged.unreadable.map((u) => u.field)).toEqual([
         "postgresConnection.password",
      ]);
      expect(unreadableSecretField(damaged.config)).toBe(
         "postgresConnection.password",
      );
   });

   it("writes a sealed value under a name it does not seal opened, sealing on or off", () => {
      const ring = makeKeyring(KEY_A, undefined);
      const field = "postgresConnection.userName";
      const config = {
         ...warehouse(PASSWORD),
         postgresConnection: {
            host: "db.internal",
            password: PASSWORD,
            userName: seal(JSON.stringify("u"), ring.current!, {
               ...ROW,
               field: field.split("."),
            }),
         },
      };
      expect(sealConfig(config, ROW, ring)).toEqual({
         ...config,
         postgresConnection: {
            host: "db.internal",
            password: PASSWORD,
            userName: "u",
         },
      });
      const sealed = sealConfig(config, ROW, sealing(KEY_A)) as ReturnType<
         typeof warehouse
      >;
      expect(sealed.postgresConnection.userName).toBe("u");
      expect(envelopeKeyId(sealed.postgresConnection.password)).toBe(
         ring.current!.id,
      );
   });

   it("never quotes a decrypted value that is not JSON", () => {
      const ring = makeKeyring(KEY_A, undefined);
      const raw = "hunter2-not-json{";
      const sealed = seal(raw, ring.current!, {
         ...ROW,
         field: ["postgresConnection", "password"],
      });
      const read = openConfigLeniently(warehouse(sealed), ROW, "w", ring);
      expect(read.unreadable).toHaveLength(1);
      expect(read.unreadable[0].message).toMatch(/not valid JSON/);
      expect(JSON.stringify(read)).not.toContain("hunter2");
      expect(() => openConfig(warehouse(sealed), ROW, "w", ring)).toThrow(
         SecretKeyError,
      );
   });
});

describe("store.secretsKey settings", () => {
   it("accepts 32 bytes as hex or base64 and refuses anything else without quoting it", () => {
      for (const raw of [KEY_A, KEY_B, KEY_C]) {
         const { restore } = installSettings({
            env: { PUBLISHER_STORE_SECRETS_KEY: raw },
         });
         try {
            expect(settings.get("store.secretsKey")).toBe(raw);
         } finally {
            restore();
         }
      }
      const short = randomBytes(16).toString("hex");
      const { restore } = installSettings({
         env: { PUBLISHER_STORE_SECRETS_KEY: short },
      });
      try {
         let message = "";
         try {
            settings.get("store.secretsKey");
         } catch (e) {
            message = (e as Error).message;
         }
         expect(message).toContain("store.secretsKey");
         expect(message).not.toContain(short);
      } finally {
         restore();
      }
   });
});

describe("secrets at rest in the store, once a release seals (step 2)", () => {
   let close: () => Promise<void>;
   let db: CatalogDriver;
   let repo: ResourceRepository;
   let envId: string;
   let restoreSettings: (() => void) | undefined;

   // The release that seals, under the keys last set: its boot pass, and, run
   // after each write of `repo`, the store as its own writes would leave it.
   let nextRing = sealing();
   const reseal = () => resealSecrets(db, nextRing);

   const withKeys = (current?: string, previous?: string) => {
      nextRing = sealing(current, previous);
      restoreSettings?.();
      restoreSettings = installSettings({
         env: {
            ...(current ? { PUBLISHER_STORE_SECRETS_KEY: current } : {}),
            ...(previous
               ? { PUBLISHER_STORE_SECRETS_KEY_PREVIOUS: previous }
               : {}),
         },
      }).restore;
   };

   beforeEach(async () => {
      withKeys();
      const catalog = await openSpecCatalog();
      close = catalog.close;
      db = catalog.db;
      repo = new Proxy(createDuckDBRepository(db), {
         get(target, name) {
            const method = Reflect.get(target, name) as (
               ...args: unknown[]
            ) => Promise<unknown>;
            if (!/^(create|update|upsert|apply)/.test(String(name))) {
               return method.bind(target);
            }
            return async (...args: unknown[]) => {
               const answer = await method.apply(target, args);
               await reseal();
               return answer;
            };
         },
      });
      envId = (await repo.createEnvironment({ name: "env", path: "/tmp/env" }))
         .id;
   });

   afterEach(async () => {
      await close().catch(() => undefined);
      restoreSettings?.();
      restoreSettings = undefined;
   });

   /** Every stored text a secret could be in: the config columns and the secrets table. */
   const storedText = async () => {
      const parts: unknown[] = [];
      for (const table of ["connections", "storage_destinations"]) {
         parts.push(await db.all(`SELECT config FROM ${table}`));
      }
      parts.push(await db.all("SELECT ciphertext, key_id FROM secrets"));
      return JSON.stringify(parts);
   };
   const create = (password = PASSWORD) =>
      repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: warehouse(password),
      });

   it("with no key, stores plaintext as before and counts it for the boot's warning", async () => {
      await create();
      expect(await storedText()).toContain(PASSWORD);
      expect(await reseal()).toEqual({
         resealed: 0,
         plaintext: 2,
         unreadable: [],
         underPrevious: 0,
      });
   });

   it("with a key, writes no plaintext anywhere and reads the secret back", async () => {
      withKeys(KEY_A);
      const created = await create();
      await repo.upsertStorageDestination({
         environmentId: envId,
         name: "lake",
         type: "ducklake",
         config: { ducklakeConnection: { catalog: { password: PASSWORD } } },
      });
      await repo.updateSyncs("env", () => [
         {
            name: "s",
            source: "src",
            package: "p",
            settings: {},
            secrets: { token: PASSWORD },
         },
      ]);
      const text = await storedText();
      expect(text).not.toContain(PASSWORD);
      expect(text).toContain(idOf(KEY_A));
      expect((await repo.getConnectionById(created.id))!.config).toMatchObject(
         warehouse(PASSWORD),
      );
      expect((await repo.listStorageDestinations(envId))[0].config).toEqual({
         name: "lake",
         type: "ducklake",
         ducklakeConnection: { catalog: { password: PASSWORD } },
      });
      expect((await repo.listSyncs(envId))[0].secrets).toEqual({
         token: PASSWORD,
      });
   });

   it("reads legacy plaintext, and re-encrypts it at boot", async () => {
      const created = await create();
      const other = await repo.createConnection({
         environmentId: envId,
         name: "v",
         type: "postgres",
         config: warehouse("other-password"),
      });
      withKeys(KEY_A);
      expect((await repo.getConnectionById(created.id))!.config).toMatchObject(
         warehouse(PASSWORD),
      );
      expect(await storedText()).toContain(PASSWORD);
      expect(await storedText()).toContain("other-password");
      const outcome = await reseal();
      expect(outcome.unreadable).toEqual([]);
      expect(outcome.resealed).toBe(4); // each config and its secrets row
      expect(await storedText()).not.toContain(PASSWORD);
      expect(await storedText()).not.toContain("other-password");
      expect((await repo.getConnectionById(other.id))!.config).toMatchObject({
         ...warehouse("other-password"),
         name: "v",
      });
      expect((await reseal()).resealed).toBe(0);
   });

   it("rotates: the boot re-encrypts under the new key, which then reads alone", async () => {
      withKeys(KEY_A);
      const created = await create();
      withKeys(KEY_B, KEY_A);
      expect((await reseal()).resealed).toBe(2);
      const text = await storedText();
      expect(text).not.toContain(idOf(KEY_A));
      expect(text).toContain(idOf(KEY_B));
      withKeys(KEY_B);
      expect((await repo.getConnectionById(created.id))!.config).toMatchObject(
         warehouse(PASSWORD),
      );
   });

   it("with only the previous key, the boot writes everything back as plaintext (the step before a rollback)", async () => {
      withKeys(KEY_A);
      await create();
      withKeys(undefined, KEY_A);
      expect((await reseal()).resealed).toBe(2);
      const text = await storedText();
      expect(text).toContain(PASSWORD);
      expect(text).not.toContain("$pubsec$");
      const keyIds = await db.all<{ key_id: string | null }>(
         "SELECT key_id FROM secrets",
      );
      expect(keyIds.every((r) => r.key_id === null)).toBe(true);
   });

   it("with the wrong key, a read marks the secret unreadable and shows no ciphertext, and the boot leaves the rows and names them", async () => {
      withKeys(KEY_A);
      const created = await create();
      withKeys(KEY_B);
      const read = await repo.getConnectionById(created.id);
      expect(unreadableSecretField(read!.config)).toBe(
         "postgresConnection.password",
      );
      // At its own field, and the rest of the entry as it is.
      expect(read!.config).toEqual(warehouse(UNREADABLE_SECRET));
      expect(JSON.stringify(read)).not.toContain(PASSWORD);
      expect(JSON.stringify(read)).not.toContain(idOf(KEY_A));
      const before = await storedText();
      const outcome = await reseal();
      expect(outcome.resealed).toBe(0);
      expect(outcome.unreadable).toHaveLength(2);
      expect(outcome.unreadable[0]).toBe(
         "connections/w (postgresConnection.password)",
      );
      expect(await storedText()).toBe(before);
      withKeys(KEY_A);
      expect((await repo.getConnectionById(created.id))!.config).toMatchObject(
         warehouse(PASSWORD),
      );
   });

   it("names a damaged secrets row at boot, with a key or none, and never counts it as plaintext", async () => {
      withKeys(KEY_A);
      const created = await create();
      await db.run(
         "UPDATE secrets SET ciphertext = '$pubsec$v1$cut', key_id = NULL",
      );
      const ref = secretRef("connections", created.id);
      for (const seals of [true, false]) {
         // No key first: with one, a release that does not seal opens the
         // row's config, which is then plaintext to count.
         for (const keys of [[], [KEY_A]] as string[][]) {
            const outcome = await resealSecrets(
               db,
               makeKeyring(keys[0], undefined, seals),
            );
            expect(outcome.unreadable).toContain(ref);
            expect(outcome.plaintext).toBe(0);
         }
      }
   });

   it("a value swapped between two rows does not decrypt in either", async () => {
      withKeys(KEY_A);
      const a = await create();
      const b = await repo.createConnection({
         environmentId: envId,
         name: "v",
         type: "postgres",
         config: warehouse("other-password"),
      });
      const rows = await db.all<{ ref: string; ciphertext: string }>(
         "SELECT ref, ciphertext FROM secrets ORDER BY ref",
      );
      expect(rows).toHaveLength(2);
      await db.run("UPDATE secrets SET ciphertext = ? WHERE ref = ?", [
         rows[1].ciphertext,
         rows[0].ref,
      ]);
      // Only the row that holds another's secret is unreadable.
      const read = await readSecrets(db, [rows[0].ref, rows[1].ref]);
      expect(read.found.has(rows[0].ref)).toBe(false);
      expect([...read.unreadable]).toEqual([rows[0].ref]);
      expect(read.found.has(rows[1].ref)).toBe(true);
      for (const { id } of [a, b]) {
         const config = (await repo.getConnectionById(id))!.config;
         expect(unreadableSecretField(config)).toBe(
            rows[0].ref === secretRef("connections", id)
               ? "postgresConnection.password"
               : undefined,
         );
      }
   });

   it("does not read another row's secret through a secret_ref pointed at it, and sending the secret again repairs it", async () => {
      withKeys(KEY_A);
      const victim = await create();
      const other = await repo.createEnvironment({
         name: "other",
         path: "/tmp/other",
      });
      const aimed = await repo.createConnection({
         environmentId: other.id,
         name: "v",
         type: "postgres",
         config: warehouse("other-password"),
      });
      const aim = (table: string, id: string) =>
         db.run(`UPDATE ${table} SET secret_ref = ? WHERE id = ?`, [
            secretRef("connections", victim.id),
            id,
         ]);
      await aim("connections", aimed.id);
      const lake = await repo.upsertStorageDestination({
         environmentId: other.id,
         name: "lake",
         type: "ducklake",
         config: { ducklakeConnection: { catalog: { password: "p" } } },
      });
      await aim("storage_destinations", lake.id);
      await nameSecretFields(db);

      const read = (await repo.getConnectionById(aimed.id))!.config;
      expect(JSON.stringify(read)).not.toContain(PASSWORD);
      expect(unreadableSecretField(read)).toBe("postgresConnection.password");
      const destination = await repo.getStorageDestinationByName(
         other.id,
         "lake",
      );
      expect(JSON.stringify(destination)).not.toContain(PASSWORD);
      expect(unreadableSecretField(destination!.config)).toBe(
         "ducklakeConnection.catalog.password",
      );

      // A new host alone is refused; a new password is the row's own again.
      await expect(
         repo.updateConnection(aimed.id, {
            config: { postgresConnection: { host: "elsewhere.example" } },
         }),
      ).rejects.toThrow("send postgresConnection.password.");
      await repo.updateConnection(aimed.id, { config: warehouse("new-pw") });
      expect((await repo.getConnectionById(aimed.id))!.config).toMatchObject({
         ...warehouse("new-pw"),
         name: "v",
      });
      // The row it was aimed at reads as before, also beside it.
      await aim("connections", aimed.id);
      await db.run("UPDATE connections SET environment_id = ?", [envId]);
      const listed = await repo.listConnections(envId);
      expect(listed.find((c) => c.id === victim.id)!.config).toMatchObject(
         warehouse(PASSWORD),
      );
      expect(
         unreadableSecretField(listed.find((c) => c.id === aimed.id)!.config),
      ).toBe("postgresConnection.password");
   });

   it("a renamed connection still decrypts: its values are bound to the row's id", async () => {
      withKeys(KEY_A);
      const created = await create();
      await repo.updateConnection(created.id, { name: "renamed" });
      const read = await repo.getConnectionById(created.id);
      expect(read!.name).toBe("renamed");
      expect(read!.config).toMatchObject({
         ...warehouse(PASSWORD),
         name: "renamed",
      });
      expect((await reseal()).unreadable).toEqual([]);
   });

   it("leaves an unchanged connection alone in an environment change, sealed or not", async () => {
      withKeys(KEY_A);
      const created = await create();
      const before = await repo.getConnectionById(created.id);
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "w", type: "postgres", config: warehouse(PASSWORD) },
         ],
      });
      const after = await repo.getConnectionById(created.id);
      expect(after!.revision).toBe(before!.revision);
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "w", type: "postgres", config: warehouse("changed-pw") },
         ],
      });
      expect((await repo.getConnectionById(created.id))!.config).toMatchObject(
         warehouse("changed-pw"),
      );
      expect(await storedText()).not.toContain("changed-pw");
   });

   it("leaves an unreadable connection alone when a change sends it back as read, and writes a new secret", async () => {
      withKeys(KEY_A);
      const created = await create();
      withKeys(KEY_B);
      const read = await repo.getConnectionById(created.id);
      const before = await storedText();
      await repo.applyEnvironmentChange(envId, {
         connections: [
            {
               name: "w",
               type: "postgres",
               // With what a loaded environment's entry gains.
               config: {
                  ...read!.config,
                  resource: "/connections/w",
                  attributes: { isPool: true },
               },
            },
            { name: "v", type: "postgres", config: warehouse("other") },
         ],
      });
      expect((await repo.getConnectionById(created.id))!.revision).toBe(
         read!.revision,
      );
      withKeys(KEY_A);
      expect((await repo.getConnectionById(created.id))!.config).toMatchObject(
         warehouse(PASSWORD),
      );
      expect(before).toContain(idOf(KEY_A));
      withKeys(KEY_B);
      await repo.applyEnvironmentChange(envId, {
         connections: [
            { name: "w", type: "postgres", config: warehouse("resent-pw") },
         ],
      });
      expect((await repo.getConnectionById(created.id))!.config).toMatchObject(
         warehouse("resent-pw"),
      );
   });

   describe("an update over secrets no key opens", () => {
      const TUNNEL_KEY = "made-up-tunnel-key";
      const KEY_FIELD = "proxy.ssh.privateKey";
      const PW_FIELD = "postgresConnection.password";
      type Config = Record<string, unknown>;
      /** Two secrets, in two parts of the entry. */
      const tunneled = (password: unknown, privateKey: unknown): Config => ({
         ...warehouse(PASSWORD),
         postgresConnection: { host: "db.internal", userName: "u", password },
         proxy: { type: "ssh", ssh: { host: "b", username: "u", privateKey } },
      });

      /** Every way a stored entry is written over. */
      const writes: Record<string, (config: Config) => Promise<unknown>> = {
         "a connection's update": async (config) => {
            const [row] = await repo.listConnections(envId);
            return repo.updateConnection(row!.id, { config });
         },
         "an environment's connections": (config) =>
            repo.applyEnvironmentChange(envId, {
               connections: [{ name: "w", type: "postgres", config }],
            }),
         "an environment's storage destinations": (config) =>
            repo.applyEnvironmentChange(envId, {
               storageDestinations: [{ name: "w", type: "postgres", config }],
            }),
         "a storage destination's upsert": (config) =>
            repo.upsertStorageDestination({
               environmentId: envId,
               name: "w",
               type: "postgres",
               config,
            }),
      };
      const stored = async (how: string) =>
         (how.includes("destination")
            ? await repo.listStorageDestinations(envId)
            : await repo.listConnections(envId))[0]!;

      /** An entry of each kind, sealed under a key this server then loses. */
      const seedThenLoseKey = async (config: Config) => {
         withKeys(KEY_A);
         await repo.createConnection({
            environmentId: envId,
            name: "w",
            type: "postgres",
            config,
         });
         await repo.upsertStorageDestination({
            environmentId: envId,
            name: "w",
            type: "postgres",
            config,
         });
         withKeys(KEY_B);
      };

      for (const [how, write] of Object.entries(writes)) {
         it(`keeps them all, naming those not sent: ${how}`, async () => {
            await seedThenLoseKey(tunneled(PASSWORD, TUNNEL_KEY));
            const before = await storedText();
            const kept = (await stored(how)).config;
            // Carried over as an update that sends neither does, one secret
            // sent and the other carried, left blank, or dropped with its part
            // of the entry; and another way to log in, which drops the old.
            const { proxy: _dropped, ...withoutProxy } = tunneled("new-pw", "");
            for (const [next, lost, sent] of [
               [{ ...kept, sessionLimit: 3 }, [PW_FIELD, KEY_FIELD], undefined],
               [tunneled("new-pw", UNREADABLE_SECRET), [KEY_FIELD], PW_FIELD],
               [tunneled("new-pw", ""), [KEY_FIELD], PW_FIELD],
               [withoutProxy, [KEY_FIELD], PW_FIELD],
               [
                  {
                     ...tunneled(undefined, "new-key"),
                     postgresConnection: { connectionString: "new-pw" },
                  },
                  [PW_FIELD],
                  KEY_FIELD,
               ],
            ] as [Config, string[], string | undefined][]) {
               const error = await write(next).then(
                  () => undefined,
                  (e: unknown) => e as Error,
               );
               expect(error).toBeInstanceOf(SecretKeyError);
               expect(internalErrorToHttpError(error!).status).toBe(400);
               for (const field of lost)
                  expect(error!.message).toContain(field);
               if (sent) expect(error!.message).not.toContain(sent);
               for (const value of ["new-pw", "new-key", "$pubsec$"]) {
                  expect(error!.message).not.toContain(value);
               }
               expect(await storedText()).toBe(before);
            }
            // The key set again, everything is still there.
            withKeys(KEY_A);
            expect((await stored(how)).config).toMatchObject(
               tunneled(PASSWORD, TUNNEL_KEY),
            );
         });

         it(`replaces them when every one is sent, null for one no longer needed: ${how}`, async () => {
            await seedThenLoseKey(tunneled(PASSWORD, TUNNEL_KEY));
            await write(tunneled("new-pw", null));
            expect((await stored(how)).config).toMatchObject(
               tunneled("new-pw", null),
            );
         });
      }

      it("matches an attached database by its name, not its place", async () => {
         const attached = (name: string, password: string) => ({
            name,
            type: "postgres",
            postgresConnection: { host: "h", password },
         });
         const config = (...databases: unknown[]) => ({
            name: "w",
            type: "duckdb",
            duckdbConnection: { attachedDatabases: databases },
         });
         await seedThenLoseKey(
            config(attached("a", "pw-a"), attached("b", "pw-b")),
         );
         const [row] = await repo.listConnections(envId);
         await expect(
            repo.updateConnection(row!.id, {
               config: config(attached("b", "new-b"), attached("c", "new-c")),
            }),
         ).rejects.toThrow(
            /send duckdbConnection\.attachedDatabases\[0\]\.postgresConnection\.password\. /,
         );
         await repo.updateConnection(row!.id, {
            config: config(attached("b", "new-b"), attached("a", "new-a")),
         });
         expect(
            (await repo.getConnectionById(row!.id))!.config.duckdbConnection,
         ).toEqual({
            attachedDatabases: [attached("b", "new-b"), attached("a", "new-a")],
         });
      });

      it("keeps those of a row not yet split, whose environment is sent again", async () => {
         await seedThenLoseKey(tunneled(PASSWORD, TUNNEL_KEY));
         await db.run(
            "UPDATE connections SET settings = NULL, secret_ref = NULL",
         );
         const before = await storedText();
         const send = (config: Config) =>
            repo.applyEnvironmentChange(envId, {
               connections: [{ name: "w", type: "postgres", config }],
            });
         await expect(send(tunneled("new-pw", ""))).rejects.toThrow(KEY_FIELD);
         expect(await storedText()).toBe(before);
         await send(tunneled("new-pw", "new-key"));
         expect((await repo.listConnections(envId))[0]!.config).toMatchObject(
            tunneled("new-pw", "new-key"),
         );
      });

      it("still names them once config holds none, for a row this release or the one before wrote", async () => {
         await seedThenLoseKey(tunneled(PASSWORD, TUNNEL_KEY));
         for (const byTheReleaseBefore of [false, true]) {
            if (byTheReleaseBefore) {
               withKeys(KEY_A);
               await db.run("UPDATE connections SET settings = ?", [
                  JSON.stringify(splitSettings(tunneled("", "")).settings),
               ]);
               const { revision } = (await repo.listConnections(envId))[0]!;
               await nameSecretFields(db);
               expect((await repo.listConnections(envId))[0]).toMatchObject({
                  revision,
                  config: tunneled(PASSWORD, TUNNEL_KEY),
               });
               withKeys(KEY_B);
            }
            await db.run("UPDATE connections SET config = '{}'");
            const settings = JSON.stringify(
               await db.all("SELECT settings FROM connections"),
            );
            expect(settings).toContain("secretFields");
            expect(settings).not.toContain(PASSWORD);
            const [row] = await repo.listConnections(envId);
            expect(row!.config).toEqual(
               tunneled(UNREADABLE_SECRET, UNREADABLE_SECRET),
            );
            await expect(
               repo.updateConnection(row!.id, {
                  config: tunneled("new-pw", UNREADABLE_SECRET),
               }),
            ).rejects.toThrow(`send ${KEY_FIELD}.`);
         }
      });

      it("names what the secret holds, not what an older release kept of a request", async () => {
         await seedThenLoseKey(tunneled(PASSWORD, TUNNEL_KEY));
         withKeys(KEY_A);
         // The release before stores a `secretFields` a client sent as a setting.
         await db.run("UPDATE connections SET settings = ?", [
            JSON.stringify({
               ...splitSettings(tunneled("", "")).settings,
               secretFields: { postgresConnection: { token: true } },
            }),
         ]);
         await nameSecretFields(db);
         withKeys(KEY_B);
         const [row] = await repo.listConnections(envId);
         expect(row!.config).toEqual(
            tunneled(UNREADABLE_SECRET, UNREADABLE_SECRET),
         );
      });

      it("writes none when their fields are not known, and still lets the entry be deleted", async () => {
         await seedThenLoseKey(warehouse(PASSWORD));
         // Written before the names were kept, and the key lost before an open
         // that would have added them.
         await db.run("UPDATE connections SET settings = ?, config = '{}'", [
            JSON.stringify(splitSettings(warehouse("")).settings),
         ]);
         await nameSecretFields(db);
         const [row] = await repo.listConnections(envId);
         expect(row!.config).toMatchObject({
            postgresConnection: { host: "db.internal", userName: "u" },
         });
         expect(unreadableSecretField(row!.config)).toBe(
            "postgresConnection.secrets",
         );
         const before = await storedText();
         for (const config of [
            warehouse("new-pw"),
            {
               ...warehouse("new-pw"),
               postgresConnection: { password: "new-pw", secrets: "guess" },
            },
         ]) {
            await expect(
               repo.updateConnection(row!.id, { config }),
            ).rejects.toThrow(SecretKeyError);
         }
         expect(await storedText()).toBe(before);
         await repo.deleteConnection(row!.id);
         expect(await repo.listConnections(envId)).toEqual([]);
      });
   });

   it("refuses to store an envelope-shaped value no key opens, with a key or without", async () => {
      const forged = seal(PASSWORD, makeKeyring(KEY_B, undefined).current!, AT);
      for (const keys of [[KEY_A], []] as string[][]) {
         withKeys(...keys);
         await expect(create(forged)).rejects.toThrow(SecretKeyError);
      }
      const damaged =
         seal(PASSWORD, makeKeyring(KEY_A, undefined).current!, AT).slice(
            0,
            -2,
         ) + "AA";
      withKeys(KEY_A);
      await expect(create(damaged)).rejects.toThrow(/could not be decrypted/);
   });

   it("answers 400 for a write that sends an envelope no key opens", () => {
      const error = new SecretKeyError("The secret of w is encrypted");
      expect(error).toBeInstanceOf(BadRequestError);
      expect(internalErrorToHttpError(error, { log: false }).status).toBe(400);
   });

   it("a sync secret no key opens reads as none, is named without its value, and is kept by a write that sends none", async () => {
      withKeys(KEY_A);
      const sync = (settings: Record<string, unknown>, secrets = {}) => ({
         name: "s",
         source: "stripe",
         package: "p",
         settings,
         secrets,
      });
      await repo.updateSyncs("env", () => [sync({}, { api_key: PASSWORD })]);
      // A secrets row whose plaintext is not JSON, sealed for its ref.
      const ref = "syncs/not-json";
      await db.run(
         "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
         [
            ref,
            sealSecretRow(
               "hunter2-not-json{",
               ref,
               makeKeyring(KEY_A, undefined),
            ).ciphertext,
            idOf(KEY_A),
            "2026-01-01",
            "2026-01-01",
         ],
      );
      const read = await readSecrets(db, [ref]);
      expect(read.unreadable.has(ref)).toBe(true);

      withKeys(KEY_B);
      const errors = spyOn(logger, "error");
      try {
         const stored = await repo.getSync(envId, "s");
         expect(stored!.secrets).toEqual({});
         expect(stored!.secretsUnreadable).toBe(true);
         await repo.getSync(envId, "s");
         // Logged, naming the ref, never the value.
         const lines = errors.mock.calls.map((c) => JSON.stringify(c));
         expect(lines.length).toBeGreaterThan(0);
         expect(lines.join()).not.toContain(PASSWORD);
         // An edit that sends no secret keeps the stored one.
         await repo.updateSyncs("env", (current) =>
            current.map((s) => ({ ...sync({ a: 1 }), secrets: s.secrets })),
         );
      } finally {
         errors.mockRestore();
      }
      withKeys(KEY_A);
      const after = await repo.getSync(envId, "s");
      expect(after!.settings).toEqual({ a: 1 });
      expect(after!.secrets).toEqual({ api_key: PASSWORD });
      expect(after!.secretsUnreadable).toBeUndefined();
      // A write that changes the source still drops it, as before.
      await repo.updateSyncs("env", () => [
         { ...sync({ a: 1 }), source: "github" },
      ]);
      expect((await repo.getSync(envId, "s"))!.secrets).toEqual({});
      expect(
         await db.all(
            "SELECT ref FROM secrets WHERE ref LIKE 'syncs/%' AND ref <> ?",
            [ref],
         ),
      ).toEqual([]);
   });

   it("re-seals at boot a plaintext row that kept the current key's key_id, and refuses a damaged envelope by name", async () => {
      withKeys(KEY_A);
      await create();
      const ref = (await db.get<{ ref: string }>("SELECT ref FROM secrets"))!
         .ref;
      await db.run("UPDATE secrets SET ciphertext = ? WHERE ref = ?", [
         JSON.stringify({ postgresConnection: { password: PASSWORD } }),
         ref,
      ]);
      expect((await reseal()).resealed).toBe(1);
      expect(await storedText()).not.toContain(PASSWORD);
      await db.run("UPDATE secrets SET ciphertext = ? WHERE ref = ?", [
         "$pubsec$v1$damaged",
         ref,
      ]);
      // A damaged row is left out of the read, never read as text.
      const read = await readSecrets(db, [ref]);
      expect(read.found.has(ref)).toBe(false);
      expect(read.unreadable.has(ref)).toBe(true);
      expect(() =>
         openSecretRow({ ref, ciphertext: "$pubsec$v1$damaged", key_id: null }),
      ).toThrow(SecretKeyError);
   });
});

describe("secrets at rest in the store, in this release (step 1: read, never write)", () => {
   let close: () => Promise<void>;
   let db: CatalogDriver;
   let repo: ResourceRepository;
   let envId: string;
   let restoreSettings: (() => void) | undefined;

   const withKeys = (current?: string, previous?: string) => {
      restoreSettings?.();
      restoreSettings = installSettings({
         env: {
            ...(current ? { PUBLISHER_STORE_SECRETS_KEY: current } : {}),
            ...(previous
               ? { PUBLISHER_STORE_SECRETS_KEY_PREVIOUS: previous }
               : {}),
         },
      }).restore;
   };

   beforeEach(async () => {
      withKeys();
      const catalog = await openSpecCatalog();
      close = catalog.close;
      db = catalog.db;
      repo = createDuckDBRepository(db);
      envId = (await repo.createEnvironment({ name: "env", path: "/tmp/env" }))
         .id;
   });

   afterEach(async () => {
      await close().catch(() => undefined);
      restoreSettings?.();
      restoreSettings = undefined;
   });

   const create = () =>
      repo.createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: warehouse(PASSWORD),
      });

   it("writes plaintext with a key set, and the boot changes nothing", async () => {
      withKeys(KEY_A);
      await create();
      const text = JSON.stringify([
         await db.all("SELECT config FROM connections"),
         await db.all("SELECT ciphertext, key_id FROM secrets"),
      ]);
      expect(text).toContain(PASSWORD);
      expect(text).not.toContain("$pubsec$");
      expect((await resealSecrets(db)).resealed).toBe(0);
   });

   /** Every column that holds a secret, as text. */
   const storedText = async () =>
      JSON.stringify([
         await db.all("SELECT config FROM connections ORDER BY name"),
         await db.all("SELECT config FROM storage_destinations ORDER BY name"),
         await db.all(
            "SELECT ref, ciphertext, key_id FROM secrets ORDER BY ref",
         ),
      ]);
   const passwordOf = async (name: string) =>
      (
         (await repo.getConnectionByName(envId, name))!.config as ReturnType<
            typeof warehouse
         >
      ).postgresConnection.password;
   const addOther = (name: string) =>
      repo.createConnection({
         environmentId: envId,
         name,
         type: "postgres",
         config: { ...warehouse(OTHER_PASSWORD), name },
      });
   /** A store a release that seals wrote, under `KEY_A`: one of each kind of entry. */
   const sealedStore = async () => {
      withKeys(KEY_A);
      await create();
      await repo.upsertStorageDestination({
         environmentId: envId,
         name: "lake",
         type: "ducklake",
         config: { ducklakeConnection: { catalog: { password: PASSWORD } } },
      });
      await repo.updateSyncs("env", () => [
         {
            name: "s",
            source: "stripe",
            package: "p",
            settings: {},
            secrets: { api_key: PASSWORD },
         },
      ]);
      await resealSecrets(db, sealing(KEY_A));
      const text = await storedText();
      expect(text).not.toContain(PASSWORD);
      return text;
   };

   it("leaves what a release that seals wrote sealed, over two starts, and reads it", async () => {
      const sealed = await sealedStore();
      for (let i = 0; i < 2; i++) {
         expect(await resealSecrets(db)).toEqual({
            resealed: 0,
            plaintext: 0,
            unreadable: [],
            underPrevious: 0,
         });
         expect(await storedText()).toBe(sealed);
         expect(await passwordOf("w")).toBe(PASSWORD);
      }
      expect(
         (await repo.getStorageDestinationByName(envId, "lake"))!.config,
      ).toMatchObject({
         ducklakeConnection: { catalog: { password: PASSWORD } },
      });
      expect((await repo.getSync(envId, "s"))!.secrets).toEqual({
         api_key: PASSWORD,
      });
   });

   it("leaves each entry of a mixed store as it is, and writes a new one as plaintext", async () => {
      const sealed = await sealedStore();
      await addOther("x");
      const mixed = await storedText();
      expect(mixed).toContain(OTHER_PASSWORD);
      expect(mixed).not.toContain(PASSWORD);
      expect((await resealSecrets(db)).resealed).toBe(0);
      expect(await storedText()).toBe(mixed);
      expect(await passwordOf("w")).toBe(PASSWORD);
      expect(await passwordOf("x")).toBe(OTHER_PASSWORD);
      // The release that seals takes the store back, whatever this one wrote.
      const ring = sealing(KEY_A);
      expect((await resealSecrets(db, ring)).resealed).toBe(2);
      expect(await storedText()).not.toContain(OTHER_PASSWORD);
      expect((await resealSecrets(db, ring)).resealed).toBe(0);
      expect(sealed).not.toContain(OTHER_PASSWORD);
   });

   it("an edit of a sealed entry writes that entry as plaintext, and keeps a secret it does not send", async () => {
      await sealedStore();
      const row = (await repo.getConnectionByName(envId, "w"))!;
      // As the connection route merges it: the stored secret carried along.
      const kept = row.config as ReturnType<typeof warehouse>;
      await repo.updateConnection(row.id, {
         config: {
            ...kept,
            postgresConnection: { ...kept.postgresConnection, host: "new" },
         },
      });
      expect(await passwordOf("w")).toBe(PASSWORD);
      await repo.updateConnection(row.id, {
         config: warehouse(OTHER_PASSWORD),
      });
      expect(await passwordOf("w")).toBe(OTHER_PASSWORD);
      expect((await resealSecrets(db)).resealed).toBe(0);
      const text = await storedText();
      expect(text).toContain(OTHER_PASSWORD);
      // The other entries are as sealed as they were.
      expect(text).not.toContain(PASSWORD);
   });

   it("changes nothing with no key or a wrong one, and names each entry it cannot open", async () => {
      const sealed = await sealedStore();
      for (const key of [undefined, KEY_B]) {
         withKeys(key);
         for (let i = 0; i < 2; i++) {
            const outcome = await resealSecrets(db);
            expect(outcome.resealed).toBe(0);
            expect(outcome.unreadable).toHaveLength(5);
            expect(outcome.unreadable.slice(0, 2)).toEqual([
               "connections/w (postgresConnection.password)",
               "storage_destinations/lake (ducklakeConnection.catalog.password)",
            ]);
            expect(await storedText()).toBe(sealed);
         }
      }
      withKeys(KEY_A);
      expect(await passwordOf("w")).toBe(PASSWORD);
   });

   it("leaves a store sealed under the previous key as it is while a key rotates, and counts what still needs that key", async () => {
      const sealed = await sealedStore();
      withKeys(KEY_B, KEY_A);
      for (let i = 0; i < 2; i++) {
         expect(await resealSecrets(db)).toEqual({
            resealed: 0,
            plaintext: 0,
            unreadable: [],
            underPrevious: 5,
         });
      }
      expect(await storedText()).toBe(sealed);
      expect(await passwordOf("w")).toBe(PASSWORD);
   });

   it("decrypts every value back to plaintext once the key is set as the previous one alone", async () => {
      await sealedStore();
      withKeys(undefined, KEY_A);
      expect((await resealSecrets(db)).resealed).toBe(5);
      expect(await storedText()).not.toContain("$pubsec$");
      expect((await resealSecrets(db)).resealed).toBe(0);
      withKeys();
      expect(await passwordOf("w")).toBe(PASSWORD);
   });

   it("the boot names a damaged value, and reads one sealed under any name", async () => {
      withKeys(KEY_A);
      const a = await create();
      const b = await addOther("v");
      const ring = makeKeyring(KEY_A, undefined);
      const config = {
         ...warehouse(PASSWORD),
         postgresConnection: {
            host: "db.internal",
            password: PASSWORD,
            userName: seal(JSON.stringify("u"), ring.current!, {
               table: "connections",
               rowId: a.id,
               field: ["postgresConnection", "userName"],
            }),
         },
      };
      await db.run("UPDATE connections SET config = ? WHERE id = ?", [
         JSON.stringify(config),
         a.id,
      ]);
      await db.run("UPDATE connections SET config = ? WHERE id = ?", [
         JSON.stringify(warehouse("$pubsec$v1$damaged")),
         b.id,
      ]);
      const before = await storedText();
      for (let i = 0; i < 2; i++) {
         const outcome = await resealSecrets(db);
         expect(outcome.resealed).toBe(0);
         expect(outcome.unreadable).toEqual([
            "connections/v (postgresConnection.password)",
         ]);
         expect(await storedText()).toBe(before);
      }
      // Turned off, it is decrypted, whatever its name; the damaged one stays.
      withKeys(undefined, KEY_A);
      const off = await resealSecrets(db);
      expect(off.resealed).toBe(1);
      expect(off.unreadable).toEqual([
         "connections/v (postgresConnection.password)",
      ]);
      const stored = await db.get<{ config: unknown }>(
         "SELECT config FROM connections WHERE id = ?",
         [a.id],
      );
      expect(storedJson(stored!.config)).toMatchObject({
         postgresConnection: { userName: "u", password: PASSWORD },
      });
   });

   it("splits a row that has no settings and holds a sealed secret once a key opens it, and opens without it", async () => {
      withKeys(KEY_A);
      const created = await create();
      await resealSecrets(db, sealing(KEY_A));
      await db.run("UPDATE connections SET settings = NULL, secret_ref = NULL");
      await db.run("DELETE FROM secrets");
      withKeys(KEY_B);
      expect(await rebuildMissingSettings(db)).toBe(0);
      expect(await db.all("SELECT ref FROM secrets")).toEqual([]);
      withKeys(KEY_A);
      expect(await rebuildMissingSettings(db)).toBe(1);
      // Encrypted in `config`, so encrypted in the row it is split into.
      expect(await storedText()).not.toContain(PASSWORD);
      expect((await repo.getConnectionById(created.id))!.config).toMatchObject(
         warehouse(PASSWORD),
      );
   });

   it("reads under store.secretsKeyPrevious while a key rotates", async () => {
      withKeys(KEY_A);
      const created = await create();
      await resealSecrets(db, sealing(KEY_A));
      withKeys(KEY_B, KEY_A);
      expect((await repo.getConnectionById(created.id))!.config).toMatchObject(
         warehouse(PASSWORD),
      );
   });
});
