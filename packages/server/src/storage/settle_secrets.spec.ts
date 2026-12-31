// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { randomBytes } from "node:crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Client } from "pg";
import { logger, maskedForLog } from "../logger";
import { installSettings } from "../test_helpers/settings_env";
import {
   openSpecDriver,
   SPEC_BACKEND,
   notInUtc,
} from "../test_helpers/spec_catalog";
import type { CatalogDriver, CatalogQueries } from "./catalog_driver";
import { createDuckDBRepository } from "./duckdb/DuckDBRepository";
import { initializeSchema } from "./duckdb/schema";
import {
   PostgresCatalogDriver,
   StoreLockUnavailableError,
} from "./postgres/PostgresCatalogDriver";
import { makeKeyring, seal } from "./secret_cipher";
import { looksSealed } from "./sealed_values";
import { writeSettings } from "./secrets";
import { settleSecrets } from "./settle_secrets";
import { StorageManager } from "./StorageManager";
import { unusableStoreReason } from "./unusable_store";

/**
 * What a start does to the store's secrets: each connection and storage
 * destination is stored once, by the cases of docs/local-state.md ("One copy
 * of each entry"), and every secret is encrypted when a key is set. Opened
 * through StorageManager, as the server opens its store, on this run's backend
 * (PUBLISHER_TEST_CATALOG).
 */

// Entry A is the one in `settings`, entry B the one in `config`.
const A = { host: "a.internal", password: "hunter2-secret-of-a" };
const B = { host: "b.internal", password: "correct-horse-secret-of-b" };
const SECRETS = [A.password, B.password, "made-up-tunnel-key"];
const KEY = randomBytes(32).toString("hex");
const NEXT_KEY = randomBytes(32).toString("base64");
const KEYS = [KEY, NEXT_KEY];

type Json = Record<string, unknown>;
type Table = "connections" | "storage_destinations";

const entry = (login: { host: string; password?: string | null }): Json => ({
   name: "w",
   type: "postgres",
   postgresConnection: { port: 5432, userName: "u", ...login },
});
/** An entry's settings as every release since 0.26.2 splits them. */
const settingsOf = (host: string, fields: unknown = NAMED): Json => ({
   schemaVersion: 1,
   postgresConnection: { port: 5432, userName: "u", host },
   ...(fields === undefined ? {} : { secretFields: fields }),
});
const NAMED = { postgresConnection: { password: true } };
const secretOf = (password: string) => ({ postgresConnection: { password } });

const NOT_SETTLED = "store_entry_not_settled";
const DIFFERED = "store_entry_copies_differed";
const PLAINTEXT = "store_secrets_plaintext";
const OUTAGE = ["store_unreachable", "store_lock_lost"];

let dir: string;
let database: string;
let postgresUrl: string | undefined;
let manager: StorageManager | undefined;
let envId: string;
let restoreSettings: (() => void) | undefined;
/** The coded warnings of the last start. */
let warnings: { code: string; text: string }[];

async function onServer(statement: string): Promise<void> {
   const client = new Client({
      connectionString: process.env.PUBLISHER_TEST_POSTGRES_URL,
   });
   await client.connect();
   try {
      await client.query(statement);
   } finally {
      await client.end();
   }
}

function useKeys(current?: string, previous?: string): void {
   restoreSettings?.();
   restoreSettings = installSettings({
      env: {
         ...(current ? { PUBLISHER_STORE_SECRETS_KEY: current } : {}),
         ...(previous
            ? { PUBLISHER_STORE_SECRETS_KEY_PREVIOUS: previous }
            : {}),
      },
   }).restore;
}

/** Everything `run` logs, checked for secrets and keys, as text. */
async function logged(run: () => Promise<void>): Promise<string> {
   const spies = (["info", "warn", "error"] as const).map((level) =>
      spyOn(logger, level),
   );
   try {
      await run();
      warnings = (spies[1].mock.calls as unknown[][]).flatMap(
         ([text, meta]) => {
            const code = (meta as { code?: unknown } | undefined)?.code;
            return String(code).startsWith("store_")
               ? [{ code: String(code), text: String(text) }]
               : [];
         },
      );
      const text = JSON.stringify(spies.map((spy) => spy.mock.calls));
      for (const value of [...SECRETS, ...KEYS, A.host, B.host]) {
         expect(text).not.toContain(value);
      }
      return text;
   } finally {
      for (const spy of spies) spy.mockRestore();
   }
}

/** Close the store, and open it again as a start under these keys does; answers the codes it warned with. */
async function start(current?: string, previous?: string): Promise<string[]> {
   await manager?.close();
   useKeys(current, previous);
   await logged(async () => {
      manager = new StorageManager({
         type: "duckdb",
         duckdb: { path: path.join(dir, "publisher.db") },
         ...(postgresUrl ? { postgresUrl } : {}),
      });
      await manager.initialize();
   });
   return warnings.map(({ code }) => code);
}

const db = () => manager!.getCatalogDriver();
const repo = () => manager!.getRepository();

beforeEach(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "settle-secrets-"));
   if (SPEC_BACKEND === "postgres") {
      database = `settle_secrets_${process.pid}_${Date.now()}`;
      await onServer(`CREATE DATABASE ${database}`);
      const url = new URL(process.env.PUBLISHER_TEST_POSTGRES_URL!);
      url.pathname = `/${database}`;
      postgresUrl = notInUtc(url.toString());
   }
   await start();
   envId = (await repo().createEnvironment({ name: "env", path: "/tmp/e" })).id;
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

/** What a stored row holds before a start. */
interface Row {
   settings: Json | null;
   /** The text of its `secrets` row; none when left out. */
   secret?: unknown;
   /** Whether the row names a secret; as `secret` says when left out. */
   named?: boolean;
   /** Encrypt the secret under this key, as a release that encrypts leaves it. */
   under?: string;
   config: unknown;
}

const ROW_ID = "row-1";
const refOf = (table: Table) => `${table}/${ROW_ID}`;

async function store(table: Table, row: Row): Promise<void> {
   const now = new Date().toISOString();
   const named = row.named ?? row.secret !== undefined;
   await db().run(`DELETE FROM ${table}`);
   await db().run("DELETE FROM secrets");
   await db().run(
      `INSERT INTO ${table} (id, environment_id, name, type, config, settings, secret_ref, created_at, updated_at)
       VALUES (?, ?, 'w', 'postgres', ?, ?, ?, ?, ?)`,
      [
         ROW_ID,
         envId,
         JSON.stringify(row.config),
         row.settings === null ? null : JSON.stringify(row.settings),
         named ? refOf(table) : null,
         now,
         now,
      ],
   );
   if (row.secret === undefined) return;
   const text = JSON.stringify(row.secret);
   const key = row.under
      ? makeKeyring(row.under, undefined).current!
      : undefined;
   await db().run(
      "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
      [
         refOf(table),
         key
            ? seal(text, key, {
                 table: "secrets",
                 rowId: refOf(table),
                 field: [],
              })
            : text,
         key?.id ?? null,
         now,
         now,
      ],
   );
}

const parsed = (value: unknown) =>
   (typeof value === "string" ? JSON.parse(value) : value) as Json | null;

/** The row and its secret as they are stored. */
async function stored(table: Table) {
   const row = (await db().get<Json>(
      `SELECT config, settings, secret_ref, revision FROM ${table}`,
   ))!;
   const secret = await db().get<{ ciphertext: string }>(
      "SELECT ciphertext FROM secrets WHERE ref = ?",
      [refOf(table)],
   );
   return {
      config: parsed(row.config),
      settings: parsed(row.settings),
      secret_ref: row.secret_ref,
      revision: Number(row.revision ?? 1),
      ciphertext: secret?.ciphertext,
   };
}

/** The entry the server uses. */
async function inUse(table: Table): Promise<{
   host?: string;
   password?: string;
}> {
   const read =
      table === "connections"
         ? await repo().getConnectionByName(envId, "w")
         : await repo().getStorageDestinationByName(envId, "w");
   const { host, password } = ((read!.config as Json).postgresConnection ??
      {}) as { host?: string; password?: string };
   return {
      ...(host ? { host } : {}),
      ...(password ? { password } : {}),
   };
}

const settled: Row = {
   settings: settingsOf(A.host),
   secret: secretOf(A.password),
   config: {},
};
const DAMAGED = { host: B.host, password: "$pubsec$v1$damaged" };

/** Rows a start settles: the entry it then uses, and the column it warns it took it from. */
const SETTLES: Record<string, { row: Row; uses: object; warns?: string }> = {
   "config is {}": { row: settled, uses: A },
   "config is the same entry": {
      row: { ...settled, config: entry(A) },
      uses: A,
   },
   "config is the same entry, with what only the API or a server adds": {
      row: {
         ...settled,
         config: {
            ...entry(A),
            resource: "/api/v0/connections/w",
            withheldFields: ["postgresConnection.password"],
            secretFields: { note: "sent" },
            attributes: { canStream: true },
         },
      },
      uses: A,
   },
   "config differs and has every secret field": {
      row: { ...settled, config: entry(B) },
      uses: B,
      warns: "config",
   },
   "config differs in the secret alone": {
      row: {
         ...settled,
         config: entry({ host: A.host, password: B.password }),
      },
      uses: { host: A.host, password: B.password },
      warns: "config",
   },
   "config differs, and the entry in use holds no secret": {
      row: {
         settings: settingsOf(A.host, undefined),
         config: entry({ host: B.host }),
      },
      uses: { host: B.host },
      warns: "config",
   },
   "config differs and lacks a secret field": {
      row: { ...settled, config: entry({ host: B.host }) },
      uses: A,
      warns: "settings",
   },
   "config differs and holds null at a secret field": {
      row: { ...settled, config: entry({ host: B.host, password: null }) },
      uses: A,
      warns: "settings",
   },
   "config differs and holds an empty secret field": {
      row: { ...settled, config: entry({ host: B.host, password: "" }) },
      uses: A,
      warns: "settings",
   },
   "config is the same entry without its secret": {
      row: { ...settled, config: entry({ host: A.host }) },
      uses: A,
      warns: "settings",
   },
   "config alone holds a secret": {
      row: { settings: settingsOf(A.host, undefined), config: entry(A) },
      uses: A,
      warns: "config",
   },
   "config does not open": {
      row: { ...settled, config: entry(DAMAGED) },
      uses: A,
      warns: "settings",
   },
   "config is no entry": {
      row: { ...settled, config: ["list"] },
      uses: A,
      warns: "settings",
   },
   "no entry in settings, and config opens": {
      row: { settings: null, config: entry(B) },
      uses: B,
   },
   "no entry in settings, and config holds no secret": {
      row: { settings: null, config: entry({ host: B.host }) },
      uses: { host: B.host },
   },
   "no entry in settings, beside a live secret, and config opens": {
      row: { settings: null, secret: secretOf(A.password), config: entry(B) },
      uses: B,
   },
   "the secret is gone, and config has every field it held": {
      row: { settings: settingsOf(A.host), named: true, config: entry(B) },
      uses: B,
      warns: "config",
   },
   "the secret is gone, its fields are not named, and config has a secret": {
      row: {
         settings: settingsOf(A.host, undefined),
         named: true,
         config: entry(B),
      },
      uses: B,
      warns: "config",
   },
};

/** Rows no start settles, whatever key is set. */
const STAYS: Record<string, Row> = {
   "no entry in settings, and config is {}, beside a live secret": {
      settings: null,
      secret: secretOf(A.password),
      config: {},
   },
   "no entry in settings, and config is no entry": {
      settings: null,
      config: ["list"],
   },
   "the secret is gone, and config lacks a field it held": {
      settings: settingsOf(A.host),
      named: true,
      config: entry({ host: B.host }),
   },
   "the secret is gone, its fields are not named, and config has none": {
      settings: settingsOf(A.host, undefined),
      named: true,
      config: entry({ host: B.host }),
   },
   "the secret is gone, and config is {}": {
      settings: settingsOf(A.host),
      named: true,
      config: {},
   },
};

const KINDS: [Table, string][] = [
   ["connections", "Connection"],
   ["storage_destinations", "Storage destination"],
];

describe.each(KINDS)("a start, for %s", (table, kind) => {
   const named = `${kind} "w" in environment "env"`;

   for (const [what, { row, uses, warns }] of Object.entries(SETTLES)) {
      it(`settles a row where ${what}`, async () => {
         for (const key of [undefined, KEY]) {
            await store(table, row);
            const before = await stored(table);
            const codes = (await start(key)).filter((c) => c !== PLAINTEXT);
            expect(codes).toEqual(warns ? [DIFFERED] : []);
            if (warns) {
               const { text } = warnings.find((w) => w.code === DIFFERED)!;
               expect(text).toStartWith(named);
               expect(text).toContain(`\`${warns}\` column`);
            }
            expect(await inUse(table)).toEqual(uses);
            const after = await stored(table);
            expect(after.config).toEqual({});
            expect(after.revision).toBe(
               before.revision + (warns === "config" ? 1 : 0),
            );
            if (after.ciphertext !== undefined) {
               expect(looksSealed(after.ciphertext)).toBe(key !== undefined);
            }
            // Settled once: the next start changes nothing and warns of nothing.
            expect((await start(key)).filter((c) => c !== PLAINTEXT)).toEqual(
               [],
            );
            expect(await stored(table)).toEqual(after);
            expect(await inUse(table)).toEqual(uses);
         }
      });
   }

   for (const [what, row] of Object.entries(STAYS)) {
      it(`leaves a row where ${what}, and names it at each start until it is sent again`, async () => {
         await store(table, row);
         const before = await stored(table);
         for (const key of [undefined, KEY, NEXT_KEY]) {
            const codes = (await start(key)).filter((c) => c !== PLAINTEXT);
            expect(codes).toEqual([NOT_SETTLED]);
            const { text } = warnings.find((w) => w.code === NOT_SETTLED)!;
            expect(text).toStartWith(named);
            expect(text).toContain("no key mends");
            const { ciphertext, ...rest } = await stored(table);
            const { ciphertext: held, ...kept } = before;
            expect(rest).toEqual(kept);
            // A live secret stays; the first key encrypts it.
            expect(ciphertext === undefined).toBe(held === undefined);
            // It is read with a mark, never with half of what it was.
            expect((await inUse(table)).password ?? "$pubsec$").toStartWith(
               "$pubsec$",
            );
         }
         await send(table, entry(B));
         expect(await inUse(table)).toEqual(B);
         expect((await stored(table)).config).toEqual({});
         expect(await start(NEXT_KEY)).toEqual([]);
      });
   }

   for (const config of [{}, entry(A), entry(B), entry({ host: B.host })]) {
      it(`leaves a row whose secret no key opens, beside a config of ${Object.keys((config.postgresConnection ?? {}) as object).join("+") || "{}"}${config.postgresConnection && (config.postgresConnection as Json).host === B.host ? " (another entry)" : ""}, until a start has the key`, async () => {
         await store(table, { ...settled, under: KEY, config });
         const before = await stored(table);
         const holdsSecret = JSON.stringify(config).includes("secret-of");
         for (const key of [undefined, NEXT_KEY]) {
            expect(await start(key)).toEqual([NOT_SETTLED]);
            expect(warnings[0].text).toStartWith(named);
            expect(warnings[0].text).toContain("no configured key opens");
            // The warning, not a failed start, says plaintext stays.
            expect(warnings[0].text.includes("as plaintext")).toBe(holdsSecret);
            expect(await stored(table)).toEqual(before);
            expect((await inUse(table)).host).toBe(A.host);
            expect((await inUse(table)).password).toStartWith("$pubsec$");
         }
         await start(KEY);
         expect((await stored(table)).config).toEqual({});
         expect([A, B]).toContainEqual((await inUse(table)) as typeof A);
      });
   }

   for (const [what, settings] of Object.entries({
      "no entry in settings": null,
      "the secret is gone": settingsOf(A.host),
      "the secret is gone, its fields are not named": settingsOf(
         A.host,
         undefined,
      ),
   })) {
      it(`leaves a row where ${what}, and no key opens config, until a start has the key`, async () => {
         const key = makeKeyring(KEY, undefined).current!;
         const password = seal(JSON.stringify(B.password), key, {
            table,
            rowId: ROW_ID,
            field: ["postgresConnection", "password"],
         });
         await store(table, {
            settings,
            named: settings !== null,
            config: entry({ host: B.host, password }),
         });
         const before = await stored(table);
         for (const other of [undefined, NEXT_KEY]) {
            expect(await start(other)).toEqual([NOT_SETTLED]);
            expect(warnings[0].text).toContain("no configured key opens");
            expect(warnings[0].text).not.toContain("no key mends");
            expect(await stored(table)).toEqual(before);
         }
         await start(KEY);
         expect(await inUse(table)).toEqual(B);
         expect((await stored(table)).config).toEqual({});
      });
   }

   for (const [what, config, holds] of [
      ["a list with a password", [entry(A)], true],
      ["an entry stored as text", JSON.stringify(entry(A)), true],
      ["text that is no JSON", `{"password":"${A.password}`, true],
      ["a list with no secret", ["list"], false],
      ["a list with an encrypted secret", [entry(DAMAGED)], false],
      ["empty text", "", false],
   ] as const) {
      it(`${holds ? "says" : "does not say"} that config holds plaintext when it is ${what}`, async () => {
         await store(table, { settings: null, config });
         expect(await start(KEY)).toEqual([NOT_SETTLED]);
         expect(warnings[0].text.includes("as plaintext")).toBe(holds);
         expect(warnings[0].text).not.toContain(A.password);
      });
   }

   it("clears a plaintext config that stayed under a key once the entry is sent again", async () => {
      await store(table, { ...settled, under: KEY, config: entry(A) });
      await start(NEXT_KEY);
      expect(JSON.stringify(await stored(table))).toContain(A.password);
      await send(table, entry(B));
      const text = JSON.stringify(await stored(table));
      expect(text).not.toContain(A.password);
      expect(text).not.toContain(B.password);
      expect(await start(NEXT_KEY)).toEqual([]);
      expect(await inUse(table)).toEqual(B);
   });

   it("names an entry whose last copy of a secret an update or the settle removes", async () => {
      const removed = async (run: () => Promise<unknown>) =>
         (await logged(async () => void (await run()))).includes(
            JSON.stringify(named).slice(1, -1),
         );
      const rows: Row[] = [
         { ...settled, under: KEY, config: entry(B) },
         { settings: null, secret: secretOf(A.password), config: {} },
         {
            settings: settingsOf(A.host, {
               ...NAMED,
               proxy: { ssh: { privateKey: true } },
            }),
            named: true,
            config: entry(B),
         },
      ];
      for (const row of rows) {
         await store(table, row);
         await start(NEXT_KEY);
         expect(await removed(() => send(table, entry(B)))).toBe(true);
         expect(await removed(() => send(table, entry(A)))).toBe(false);
      }
      await store(table, {
         settings: null,
         secret: secretOf(A.password),
         config: entry(B),
      });
      const text = await logged(() => initializeSchema(db()));
      expect(text).toContain(JSON.stringify(named).slice(1, -1));
      expect(text).toContain("removed the secret stored apart from it");
   });

   /** Send the entry again, as an environment's list does. */
   async function send(to: Table, config: Json): Promise<void> {
      const list = [{ name: "w", type: "postgres", config }];
      await repo().applyEnvironmentChange(
         envId,
         to === "connections"
            ? { connections: list }
            : { storageDestinations: list },
      );
   }

   it("never uses a setting of one copy with a secret of the other", async () => {
      const tunneled = (login: typeof A, privateKey?: string): Json => ({
         ...entry(login),
         proxy: {
            type: "ssh",
            ssh: {
               host: `tunnel.${login.host}`,
               ...(privateKey ? { privateKey } : {}),
            },
         },
      });
      const inSettings = (login: typeof A, key?: string): Row => {
         const { host } = login;
         return {
            settings: {
               ...settingsOf(host, {
                  ...NAMED,
                  ...(key ? { proxy: { ssh: { privateKey: true } } } : {}),
               }),
               proxy: { type: "ssh", ssh: { host: `tunnel.${host}` } },
            },
            secret: {
               ...secretOf(login.password),
               ...(key ? { proxy: { ssh: { privateKey: key } } } : {}),
            },
            config: {},
         };
      };
      const tunnelKey = "made-up-tunnel-key";
      // B has a new password but not A's tunnel key: A, whole.
      for (const [row, uses] of [
         [{ ...inSettings(A, tunnelKey), config: tunneled(B) }, A],
         [{ ...inSettings(A), config: tunneled(B, tunnelKey) }, B],
         [
            {
               ...inSettings(A, tunnelKey),
               secret: undefined,
               named: true,
               config: tunneled(B, tunnelKey),
            },
            B,
         ],
      ] as [Row, typeof A][]) {
         await store(table, row);
         await start(KEY);
         expect(await inUse(table)).toEqual(uses);
         // The copy that is dropped can hold a secret of its own: said.
         expect(warnings.map(({ code }) => code)).toEqual([DIFFERED]);
         const { proxy } = (await stored(table)).settings as {
            proxy: { ssh: Json };
         };
         expect(proxy.ssh).toEqual({ host: `tunnel.${uses.host}` });
      }
   });
});

describe("a start, for the secrets of a store", () => {
   const ciphertexts = async () =>
      (
         await db().all<{ ciphertext: string }>(
            "SELECT ciphertext FROM secrets ORDER BY ref",
         )
      ).map((row) => row.ciphertext);

   it("warns of plaintext at each start with no key, and encrypts it once one is set", async () => {
      await store("connections", settled);
      for (let i = 0; i < 2; i++) expect(await start()).toEqual([PLAINTEXT]);
      expect(await start(KEY)).toEqual([]);
      const sealed = await ciphertexts();
      expect(sealed.every(looksSealed)).toBe(true);
      expect(await start(KEY)).toEqual([]);
      expect(await ciphertexts()).toEqual(sealed);
      expect(await inUse("connections")).toEqual(A);
   });

   it("encrypts under the new key when it rotates, after which that key reads alone", async () => {
      await store("connections", { ...settled, under: KEY });
      expect(await start(NEXT_KEY, KEY)).toEqual([]);
      expect(await start(NEXT_KEY)).toEqual([]);
      expect(await inUse("connections")).toEqual(A);
   });

   it("writes them back as plaintext, and warns, with the key set as the previous one alone", async () => {
      await store("connections", { ...settled, under: KEY });
      expect(await start(undefined, KEY)).toEqual([PLAINTEXT]);
      expect(await start()).toEqual([PLAINTEXT]);
      expect(await inUse("connections")).toEqual(A);
   });

   it("encrypts a write while a key is set, stores it once, and leaves none in config", async () => {
      await start(KEY);
      const { id } = await repo().createConnection({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: entry(A),
      });
      await repo().updateConnection(id, { config: entry(B) });
      await repo().upsertStorageDestination({
         environmentId: envId,
         name: "w",
         type: "postgres",
         config: entry(B),
      });
      const text = JSON.stringify([
         await db().all("SELECT config, settings FROM connections"),
         await db().all("SELECT config, settings FROM storage_destinations"),
         await db().all("SELECT ciphertext FROM secrets"),
      ]);
      for (const secret of SECRETS) expect(text).not.toContain(secret);
      expect((await db().get<Json>("SELECT config FROM connections"))!).toEqual(
         { config: "{}" },
      );
      expect(await inUse("connections")).toEqual(B);
      expect(await inUse("storage_destinations")).toEqual(B);
   });

   it("names an entry on one line, whatever its name holds", async () => {
      envId = (
         await repo().createEnvironment({ name: "e\nv\u0007", path: "/tmp/f" })
      ).id;
      await store("connections", { ...settled, config: entry(B) });
      await db().run("UPDATE connections SET name = ?", [
         'w"\nerror: forged\u001b[31m\u009b31m\u2028',
      ]);
      await start(KEY);
      expect(warnings[0].text).toStartWith(
         String.raw`Connection "w\"\nerror: forged\u001b[31m\u009b31m\u2028" in environment "e\nv\u0007" was stored`,
      );
   });
});

describe("a start that is stopped inside the settle", () => {
   let real: CatalogDriver;
   let close: () => Promise<void>;

   beforeEach(async () => {
      ({ db: real, close } = await openSpecDriver());
      useKeys();
      await initializeSchema(real);
      const { id } = await createDuckDBRepository(real).createEnvironment({
         name: "env",
         path: "/tmp/e",
      });
      const now = new Date().toISOString();
      for (const name of ["v", "w"]) {
         await real.run(
            `INSERT INTO connections (id, environment_id, name, type, config, settings, secret_ref, created_at, updated_at)
             VALUES (?, ?, ?, 'postgres', ?, ?, ?, ?, ?)`,
            [
               name,
               id,
               name,
               JSON.stringify(entry(B)),
               JSON.stringify(settingsOf(A.host)),
               `connections/${name}`,
               now,
               now,
            ],
         );
         await real.run(
            "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, ?, NULL, ?, ?)",
            [
               `connections/${name}`,
               JSON.stringify(secretOf(A.password)),
               now,
               now,
            ],
         );
      }
   });

   afterEach(async () => close());

   /** As a driver's own error: its text and its fields quote the row. */
   const cannotWrite = () =>
      Object.assign(new Error(`cannot write\n    at ${B.password}`), {
         code: "53100",
         detail: `Key (w)=(${B.password})`,
      });

   /** `real`, whose `nth` write of an entry or a secret fails. */
   function failingAt(
      nth: number,
      failure: () => Error = cannotWrite,
   ): {
      db: CatalogDriver;
      reached: () => boolean;
   } {
      let writes = 0;
      const checked = (sql: string) => {
         if (!/^\s*(INSERT INTO|UPDATE) (connections|secrets)/.test(sql))
            return;
         if (++writes === nth) throw failure();
      };
      const transaction: CatalogDriver["transaction"] = (fn) =>
         real.transaction((tx: CatalogQueries) =>
            fn({
               run: async (q, p) => (checked(q), tx.run(q, p)),
               all: async (q, p) => (checked(q), tx.all(q, p)),
               get: async (q, p) => tx.get(q, p),
            } as CatalogQueries),
         );
      const failing = new Proxy(real, {
         get(target, prop) {
            if (prop === "transaction") return transaction;
            const value = Reflect.get(target, prop) as unknown;
            return typeof value === "function"
               ? (value.bind(target) as unknown)
               : value;
         },
      });
      return { db: failing, reached: () => writes >= nth };
   }

   const rows = async () =>
      (
         await real.all<{ config: unknown; host: unknown; secret: string }>(
            `SELECT c.config, c.settings AS host, s.ciphertext AS secret
               FROM connections c JOIN secrets s ON s.ref = c.secret_ref ORDER BY c.name`,
         )
      ).map((row) => ({
         config: parsed(row.config),
         host: (parsed(row.host)!.postgresConnection as Json).host,
         secret: row.secret,
      }));

   it("fails with PUBLISHER_STORE_SECRETS_NOT_SEALED when a key is set, quotes nothing, and leaves whole entries the next start settles", async () => {
      const plain = JSON.stringify(secretOf(A.password));
      let stops = 0;
      for (let nth = 1; ; nth++) {
         const before = await rows();
         const { db: failing, reached } = failingAt(nth);
         useKeys(KEY);
         let error: (Error & { code?: string }) | undefined;
         await logged(async () => {
            error = await initializeSchema(failing).then(
               () => undefined,
               (e: Error) => e,
            );
         });
         if (!reached()) {
            expect(error).toBeUndefined();
            break;
         }
         stops++;
         expect(error!.code).toBe("PUBLISHER_STORE_SECRETS_NOT_SEALED");
         expect(error!.message).toContain("53100");
         // A restart alone does not mend it.
         expect(error!.message).toContain("Mend the cause, then start again.");
         // The cause says what failed and where, and quotes nothing, as a log
         // line prints it.
         expect(error!.cause).toMatchObject({ code: "53100" });
         expect((error!.cause as Error).stack).toMatch(/\n\s+at .*:\d+/);
         expect(
            JSON.stringify(maskedForLog(error)) + Bun.inspect(error),
         ).not.toContain(B.password);
         // Never set aside: the store is sound.
         expect(unusableStoreReason(error)).toBeUndefined();
         for (const [i, row] of (await rows()).entries()) {
            // As it was, or settled whole.
            if (JSON.stringify(row) === JSON.stringify(before[i])) continue;
            expect(row).toMatchObject({ config: {}, host: B.host });
            expect(looksSealed(row.secret)).toBe(true);
         }
         expect(
            before[0].secret === plain || looksSealed(before[0].secret),
         ).toBe(true);
      }
      expect(stops).toBeGreaterThan(2);
      for (const row of await rows()) {
         expect(row).toMatchObject({ config: {}, host: B.host });
         expect(looksSealed(row.secret)).toBe(true);
      }
   });

   it("fails as any store that cannot be written when no key is set", async () => {
      const { db: failing } = failingAt(1);
      await expect(initializeSchema(failing)).rejects.toMatchObject({
         code: "53100",
      });
   });

   it("reads settled entries at once, with no transaction for any", async () => {
      useKeys(KEY);
      await logged(() => initializeSchema(real));
      const all = spyOn(real, "all");
      const transaction = spyOn(real, "transaction");
      try {
         await settleSecrets(real);
         // The entries, their secrets; no destination, so no secret of one.
         expect(all).toHaveBeenCalledTimes(3);
         // The encryption of every secret.
         expect(transaction).toHaveBeenCalledTimes(1);
      } finally {
         all.mockRestore();
         transaction.mockRestore();
      }
   });

   it("settles a row by what it holds then, not by an earlier read of it", async () => {
      const C = { host: "c.internal", password: "secret-sent-meanwhile" };
      const transaction = real.transaction.bind(real);
      let sent = false;
      const spy = spyOn(real, "transaction").mockImplementation((async (
         fn: Parameters<typeof transaction>[0],
      ) => {
         if (!sent) {
            sent = true;
            await transaction(async (tx) => {
               await tx.run("DELETE FROM connections WHERE id = 'w'");
               await writeSettings(
                  tx,
                  "connections",
                  "v",
                  entry(C),
                  new Date().toISOString(),
               );
            });
         }
         return transaction(fn);
      }) as never);
      try {
         const text = await logged(() => settleSecrets(real));
         expect(text).not.toContain(DIFFERED);
         expect(text).not.toContain(C.password);
      } finally {
         spy.mockRestore();
      }
      expect(await rows()).toEqual([
         {
            config: {},
            host: C.host,
            secret: JSON.stringify(secretOf(C.password)),
         },
      ]);
   });

   it.each([
      Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" }),
      new Error("Connection terminated unexpectedly"),
      new StoreLockUnavailableError("This server lost the store's lock."),
   ])("passes on, with a key set, what a start waits out: %p", async (lost) => {
      useKeys(KEY);
      const { db: failing } = failingAt(1, () => lost);
      await expect(initializeSchema(failing)).rejects.toBe(lost);
   });
});

describe.skipIf(SPEC_BACKEND !== "postgres")(
   "a start whose Postgres sessions drop inside the settle",
   () => {
      // Its two entries: one stored as two copies that differ, one stored once.
      const seed = async () => {
         await store("storage_destinations", { ...settled, config: entry(A) });
         const kept = (await db().get<Json>(
            "SELECT * FROM storage_destinations",
         ))!;
         const secret = (await db().get<Json>("SELECT * FROM secrets"))!;
         await store("connections", { ...settled, config: entry(B) });
         await db().run("DELETE FROM storage_destinations");
         for (const [table, row] of [
            ["storage_destinations", kept],
            ["secrets", secret],
         ] as const) {
            const columns = Object.keys(row);
            await db().run(
               `INSERT INTO ${table} (${columns.join(", ")}) VALUES (${columns.map(() => "?").join(", ")})`,
               Object.values(row),
            );
         }
      };

      /**
       * Start with the key set and the server ending every session of the
       * store just before the settle's `nth` statement, or once it has run,
       * its answer lost.
       */
      async function dropAt(nth: number, when: "before" | "after") {
         const real = Client.prototype.query as (
            ...args: unknown[]
         ) => Promise<unknown>;
         let statement: string | undefined;
         let count = 0;
         let settling = false;
         const ended = spyOn(PostgresCatalogDriver.prototype, "opened");
         const attempts = spyOn(
            PostgresCatalogDriver.prototype,
            "holdStoreLock",
         );
         const drop = () =>
            onServer(
               `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '${database}'`,
            );
         const spy = spyOn(Client.prototype, "query").mockImplementation(
            async function (this: Client, ...args: unknown[]) {
               const sql =
                  typeof args[0] === "string"
                     ? args[0]
                     : (args[0] as { text: string }).text;
               const ours =
                  this.database === database &&
                  ended.mock.calls.length === 0 &&
                  statement === undefined;
               if (ours && /^\s*SELECT t\.id, t\.name/.test(sql))
                  settling = true;
               if (!ours || !settling || ++count !== nth) {
                  return real.apply(this, args);
               }
               statement = sql.trim();
               if (when === "before") {
                  await drop();
                  return real.apply(this, args);
               }
               const lost = Object.assign(new Error("read ECONNRESET"), {
                  code: "ECONNRESET",
               });
               // A pool's query takes its answer by a callback.
               const answer = args.at(-1);
               if (typeof answer === "function") {
                  return real.apply(this, [
                     ...args.slice(0, -1),
                     () => void drop().then(() => answer(lost)),
                  ]);
               }
               await real.apply(this, args);
               await drop();
               throw lost;
            } as never,
         );
         // End each wait at once: only that it waits is in question.
         const hurry = setInterval(
            () =>
               (
                  manager as unknown as { wakeBackoff?: (() => void) | null }
               ).wakeBackoff?.(),
            20,
         );
         try {
            const codes = await start(KEY);
            return { statement, codes, attempts: attempts.mock.calls.length };
         } finally {
            clearInterval(hurry);
            for (const s of [spy, ended, attempts]) s.mockRestore();
         }
      }

      it.each(["before", "after"] as const)(
         "waits and settles all of it, the drop coming %s any statement",
         async (when) => {
            const dropped: string[] = [];
            for (let nth = 1; ; nth++) {
               await start();
               await seed();
               const { statement, codes, attempts } = await dropAt(nth, when);
               if (statement === undefined) break;
               dropped.push(statement);
               const at = `${nth}: ${statement}`;
               expect([at, attempts > 1]).toEqual([at, true]);
               // Which copy went is said, and more than once at most when the
               // drop came between saying it and the commit.
               const said = codes.filter((code) => !OUTAGE.includes(code));
               expect([at, new Set(said)]).toEqual([at, new Set([DIFFERED])]);
               expect(await inUse("connections")).toEqual(B);
               expect(await inUse("storage_destinations")).toEqual(A);
               const text = JSON.stringify([
                  await db().all("SELECT config, settings FROM connections"),
                  await db().all(
                     "SELECT config, settings FROM storage_destinations",
                  ),
                  await db().all("SELECT ciphertext FROM secrets"),
               ]);
               for (const secret of SECRETS) expect(text).not.toContain(secret);
               expect((await stored("connections")).config).toEqual({});
               expect(
                  looksSealed((await stored("connections")).ciphertext),
               ).toBe(true);
            }
            // Each kind of statement was reached: the lists, both entries'
            // transactions, and the encryption of every secret.
            for (const kind of [
               /^BEGIN/,
               /^COMMIT/,
               /^SELECT t\.id, t\.name.*\n\s*FROM storage_destinations/,
               /^INSERT INTO secrets/,
               /^UPDATE connections/,
               /^UPDATE storage_destinations/,
               /^UPDATE secrets/,
            ]) {
               expect(dropped.some((sql) => kind.test(sql))).toBe(true);
            }
         },
         240_000,
      );
   },
);
