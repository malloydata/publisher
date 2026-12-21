// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { ConnectionController } from "../../controller/connection.controller";
import { ConnectionSaveError, SyncInvalidError } from "../../errors";
import { logger } from "../../logger";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { installSettings } from "../../test_helpers/settings_env";
import { mentions } from "../../test_helpers/log_lines";
import { buildRouteApp } from "../../test_helpers/route_app";
import { startedStore } from "../../test_helpers/started_store";
import * as connectionModule from "../connections/connection";
import { changedConnectionNames, Environment } from "./environment";
import { EnvironmentStore } from "../server_root/environment_store";
import { parseEnvironmentName } from "../core/identity";

/**
 * An environment's syncs arrive in its push or the config file, are stored
 * apart from every connection, and come back without their secrets.
 */

const ENV = "sync_env";
const SECRET = "SEKRET-123";

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(() => {
   root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "env-syncs-")));
   fs.mkdirSync(path.join(root, "server"));
});

afterEach(async () => {
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

async function openStore(
   env: Record<string, string> = {},
): Promise<EnvironmentStore> {
   // One store at a time on the root: a second one opened over a store
   // still holding publisher.db cannot open it on Windows.
   await closeStore();
   restoreSettings?.();
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
      env,
   }).restore;
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
   return store;
}

async function closeStore() {
   if (!store) return;
   const current = store;
   store = undefined;
   for (const env of current.getLoadedEnvironments()) {
      await env.closeAllConnections();
   }
   await (
      current as unknown as { storageManager: { close(): Promise<void> } }
   ).storageManager.close();
}

async function restart(): Promise<EnvironmentStore> {
   return openStore();
}

type Entry = Record<string, unknown>;

const twilio = (
   secrets: Record<string, unknown> | null = { account_sid: SECRET },
   extra: Entry = {},
) => ({
   name: "twilio",
   source: "builtin:twilio",
   package: "shop",
   settings: { start_date: "2024-01-01" },
   ...(secrets === undefined ? {} : { secrets }),
   ...extra,
});

const lake = (name = "lake"): Entry => ({
   name,
   type: "postgres",
   postgresConnection: {
      host: "127.0.0.1",
      port: 5432,
      userName: "u",
      databaseName: "d",
   },
});

async function add(
   current: EnvironmentStore,
   syncs?: Entry[],
   connections: Entry[] = [lake()],
) {
   await current.addEnvironment({
      name: ENV,
      connections,
      ...(syncs ? { syncs } : {}),
   } as never);
}

async function push(current: EnvironmentStore, syncs: Entry[]) {
   await current.updateEnvironment(ENV, { name: ENV, syncs } as never);
}

async function secretsOf(current: EnvironmentStore, name = "twilio") {
   return (await current.syncs.get(ENV, name))?.secrets;
}

async function connectionRows(current: EnvironmentStore) {
   return current.storageManager.getDuckDbConnection().all<{
      name: string;
      config: string;
   }>("SELECT name, config FROM connections ORDER BY name");
}

function routes(current: EnvironmentStore) {
   return buildRouteApp({
      environmentStore: current,
      connectionController: new ConnectionController(current),
   } as never);
}

const syncNames = async (current: EnvironmentStore) =>
   (await current.syncs.list(ENV)).map((s) => s.name);

/** Fails the syncs step of the next environment changes, as a store failure in the transaction would; a change that carries none is left as it is. */
function failSyncsStep(repository: ResourceRepository) {
   const write = repository.applyEnvironmentChange.bind(repository);
   return spyOn(repository, "applyEnvironmentChange").mockImplementation(
      (id, change) =>
         write(id, {
            ...change,
            syncs:
               change.syncs &&
               (() => {
                  throw new Error("injected");
               }),
         }),
   );
}

describe("syncs on an environment push", () => {
   it("stores an environment's syncs, apart from every connection", async () => {
      const current = await openStore();
      await add(current, [twilio()]);

      const synced = await current.syncs.get(ENV, "twilio");
      expect(synced).toMatchObject({
         name: "twilio",
         source: "builtin:twilio",
         package: "shop",
         settings: { start_date: "2024-01-01" },
         secrets: { account_sid: SECRET },
      });
      expect(await syncNames(current)).toEqual(["twilio"]);

      const rows = await connectionRows(current);
      expect(rows).toHaveLength(1);
      expect(rows[0].config).not.toContain("sync");
      expect(rows[0].config).not.toContain(SECRET);
      const env = await current.getEnvironment(parseEnvironmentName(ENV));
      expect(env.listApiConnections()[0]).not.toHaveProperty("syncs");
   });

   it("stores them with no connection at all", async () => {
      const current = await openStore();
      await add(current, [twilio()], []);
      expect(await syncNames(current)).toEqual(["twilio"]);
   });

   it("keeps them across a restart", async () => {
      await add(await openStore(), [twilio()]);
      const second = await restart();
      expect(await secretsOf(second)).toEqual({ account_sid: SECRET });
   });

   it("lands the schemas at boot from the sync names alone, whatever state a secret is in", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      await current.storageManager
         .getDuckDbConnection()
         .run("UPDATE secrets SET key_id = 'k1' WHERE ref LIKE 'syncs/%'");
      await closeStore();
      const land = spyOn(Environment.prototype, "landSyncs");
      try {
         const second = await openStore();
         expect(land).toHaveBeenCalled();
         expect(land.mock.calls[0][0]).toEqual(["twilio"]);
         expect(
            second.getLoadedEnvironments().map((e) => e.getEnvironmentName()),
         ).toContain(ENV);
      } finally {
         land.mockRestore();
      }
   });

   it("loads the config file's form, with a secret read from the environment", async () => {
      process.env.SYNC_SPEC_TWILIO_SID = SECRET;
      process.env.SYNC_SPEC_STRIPE_KEY = "sk_test_from_env";
      try {
         fs.writeFileSync(
            path.join(root, "server", "publisher.config.json"),
            JSON.stringify({
               environments: [
                  {
                     name: ENV,
                     packages: [{ name: "p", location: "./p" }],
                     connections: [lake()],
                     syncs: [
                        twilio({ account_sid: "${SYNC_SPEC_TWILIO_SID}" }),
                        {
                           name: "stripe",
                           source: "builtin:stripe",
                           package: "shop",
                           secrets: { key: "${SYNC_SPEC_STRIPE_KEY}" },
                        },
                     ],
                  },
               ],
            }),
         );
         const manifest = await EnvironmentStore.reloadEnvironmentManifest(
            path.join(root, "server"),
         );
         const configured = manifest.environments[0];
         expect(configured.syncs?.[0].secrets).toEqual({
            account_sid: SECRET,
         });
         // A connection entry carries no syncs of its own.
         expect(configured.connections[0]).not.toHaveProperty("syncs");

         const current = await openStore();
         await current.addEnvironment(
            {
               name: ENV,
               connections: configured.connections,
               syncs: configured.syncs,
            },
            true,
         );
         expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
         expect(await secretsOf(current, "stripe")).toEqual({
            key: "sk_test_from_env",
         });
      } finally {
         delete process.env.SYNC_SPEC_TWILIO_SID;
         delete process.env.SYNC_SPEC_STRIPE_KEY;
      }
   });

   it("leaves a config's stored syncs alone when the file declares none", async () => {
      fs.writeFileSync(
         path.join(root, "server", "publisher.config.json"),
         JSON.stringify({
            environments: [
               {
                  name: ENV,
                  packages: [{ name: "p", location: "./p" }],
                  connections: [lake()],
               },
            ],
         }),
      );
      const manifest = await EnvironmentStore.reloadEnvironmentManifest(
         path.join(root, "server"),
      );
      expect(manifest.environments[0]).not.toHaveProperty("syncs");
   });

   it("treats a config's declared syncs as the list at a reload: one it leaves out is removed with its secrets", async () => {
      const current = await openStore();
      await add(current, [
         twilio(),
         {
            name: "extra",
            source: "builtin:url",
            package: "shop",
            secrets: { api_token: "extra-secret-value" },
         },
      ]);
      const extraRows = () =>
         current.storageManager
            .getDuckDbConnection()
            .all("SELECT ref FROM secrets WHERE ref LIKE '%/extra'");
      expect(await extraRows()).toHaveLength(1);
      fs.mkdirSync(path.join(root, "server", "p"));
      fs.writeFileSync(
         path.join(root, "server", "publisher.config.json"),
         JSON.stringify({
            environments: [
               {
                  name: ENV,
                  packages: [{ name: "p", location: "./p" }],
                  connections: [lake()],
                  syncs: [twilio()],
               },
            ],
         }),
      );
      await current.getEnvironment(parseEnvironmentName(ENV), true);
      expect(await syncNames(current)).toEqual(["twilio"]);
      expect(await extraRows()).toEqual([]);
   });

   it("keeps the stored syncs across a restart over a file that declares none of them, and a reload removes them", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      fs.mkdirSync(path.join(root, "server", "p"));
      fs.writeFileSync(
         path.join(root, "server", "publisher.config.json"),
         JSON.stringify({
            environments: [
               {
                  name: ENV,
                  packages: [{ name: "p", location: "./p" }],
                  connections: [lake()],
                  syncs: [],
               },
            ],
         }),
      );
      const restarted = await restart();
      expect(await syncNames(restarted)).toEqual(["twilio"]);
      expect(await secretsOf(restarted)).toEqual({ account_sid: SECRET });
      await restarted.getEnvironment(parseEnvironmentName(ENV), true);
      expect(await syncNames(restarted)).toEqual([]);
   });

   it("refuses a bad sync name before anything is stored, naming the rule", async () => {
      const current = await openStore();
      await expect(
         add(current, [{ ...twilio(), name: "Twilio-1" }]),
      ).rejects.toThrow(/lowercase letters, digits and underscores/);
      await expect(
         add(current, [{ ...twilio(), name: "main" }]),
      ).rejects.toThrow(/reserved/);
      await expect(add(current, [twilio(), twilio()])).rejects.toThrow(/twice/);
      await expect(
         current.addEnvironment({ name: ENV, syncs: { twilio: {} } } as never),
      ).rejects.toThrow(/must be a list/);
      expect(await connectionRows(current)).toEqual([]);
   });

   it("never quotes a secret, or the key it sits under, in a refusal", async () => {
      const current = await openStore();
      const refusals = await Promise.all(
         [
            // A secret under a key named like one, with a value of the wrong type.
            twilio({ [SECRET]: { nested: SECRET } }),
            twilio({ account_sid: 7, other: SECRET }),
            { ...twilio({ account_sid: SECRET }), name: "BAD NAME" },
         ].map((sync) =>
            add(current, [sync]).then(
               () => "accepted",
               (e: Error) => String(e),
            ),
         ),
      );
      expect(refusals.filter((r) => r === "accepted")).toEqual([]);
      expect(refusals[0]).toContain("must be an object of strings");
      expect(refusals.filter((r) => r.includes(SECRET))).toEqual([]);
   });

   it("refuses a secret a child's environment cannot carry, a NUL or over 128 KiB, and quotes neither it nor its key", async () => {
      const current = await openStore();
      for (const value of [`${SECRET}\0`, "x".repeat(128 * 1024 - 63)]) {
         const error = String(
            await add(current, [twilio({ auth_token: value })]).catch(
               (e: Error) => e,
            ),
         );
         expect(error).toContain("128 KiB");
         expect(error).not.toContain(SECRET);
         expect(error).not.toContain("auth_token");
      }
      await add(current, [twilio({ auth_token: "x".repeat(128 * 1024 - 64) })]);
   });

   it("answers an oversized push 400 before it writes anything: its connections stay as they were", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const before = await connectionRows(current);
      const big = "x".repeat(100 * 1024);
      const secrets = Object.fromEntries(
         Array.from({ length: 11 }, (_, i) => [`k${i}`, big]),
      );
      const error = String(
         await current
            .updateEnvironment(ENV, {
               name: ENV,
               connections: [lake(), lake("added")],
               syncs: [twilio(secrets)],
            } as never)
            .catch((e: Error) => e),
      );
      expect(error).toContain("over 1 MiB together");
      expect(await connectionRows(current)).toEqual(before);
   });

   it("refuses secrets over 1 MiB together, though each is under its own bound", async () => {
      const current = await openStore();
      const big = "x".repeat(100 * 1024);
      const secrets = Object.fromEntries(
         Array.from({ length: 11 }, (_, i) => [`k${i}`, big]),
      );
      const error = String(
         await add(current, [twilio(secrets)]).catch((e: Error) => e),
      );
      expect(error).toContain("over 1 MiB together");
   });

   it("refuses a push whose new secrets, kept beside the stored ones, total over 1 MiB, though each write passes alone", async () => {
      const current = await openStore();
      const big = "x".repeat(100 * 1024);
      const keys = (prefix: string, n: number) =>
         Object.fromEntries(
            Array.from({ length: n }, (_, i) => [`${prefix}${i}`, big]),
         );
      await add(current, [twilio(keys("a", 5))]);
      const error = String(
         await push(current, [twilio(keys("b", 6))]).catch((e: Error) => e),
      );
      expect(error).toContain("over 1 MiB together");
      expect(Object.keys((await secretsOf(current)) ?? {})).toEqual(
         Object.keys(keys("a", 5)),
      );
   });

   it("refuses a secret shorter than 8 characters, which the host could not tell from the data it guards, and quotes neither it nor its key", async () => {
      const current = await openStore();
      const error = String(
         await add(current, [twilio({ auth_token: "pw12345" })]).catch(
            (e: Error) => e,
         ),
      );
      expect(error).toContain(
         "a sync secret must be at least 8 characters; use the source's API token or a longer secret",
      );
      expect(error).not.toContain("pw12345");
      expect(error).not.toContain("auth_token");
      await add(current, [twilio({ auth_token: "pw123456" })]);
   });

   it("refuses a secret named for an object's prototype, which an object could not hold, and stores nothing", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      for (const key of ["__proto__", "constructor", "prototype"]) {
         // Parsed, as a request body is: `__proto__` is then an own key.
         const secrets = JSON.parse(`{"${key}": "abcdefgh"}`);
         const error = String(
            await push(current, [twilio(secrets)]).catch((e: Error) => e),
         );
         expect(error).toContain("a secret cannot be named");
         expect(error).not.toContain("abcdefgh");
      }
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
   });

   it("refuses a credential put under settings, pointing to secrets", async () => {
      const current = await openStore();
      for (const settings of [
         { password: SECRET },
         { nested: { api_key: SECRET } },
         { resources: [{ endpoint: { params: { api_key: SECRET } } }] },
      ]) {
         const error = await add(current, [{ ...twilio(), settings }]).catch(
            (e: Error) => e,
         );
         expect(String(error)).toContain("Put it in `secrets`");
         expect(String(error)).not.toContain(SECRET);
      }
      await add(current, [
         { ...twilio(), settings: { start_date: "2024-01-01" } },
      ]);
   });

   describe("a settings value that is shaped like a credential, whatever its key", () => {
      const refused = async (settings: Entry, key: string, note: string) => {
         const current = await openStore();
         const error = await add(current, [{ ...twilio(), settings }]).catch(
            (e: Error) => e,
         );
         expect(String(error), note).toContain(`its key "${key}"`);
         expect(String(error)).toContain("Put it in `secrets`");
         expect(String(error)).not.toContain(SECRET);
         expect(await syncNames(current)).toEqual([]);
      };

      it("refuses a string under a key that contains a secret name, at any depth", async () => {
         await refused({ stripe_api_key: SECRET }, "stripe_api_key", "api key");
         await refused({ github_token: SECRET }, "github_token", "token");
         await refused(
            { nested: { db_password: SECRET } },
            "nested.db_password",
            "nested",
         );
         await refused(
            { resources: [{ params: { clientSecretValue: SECRET } }] },
            "resources[0].params.clientSecretValue",
            "list",
         );
      });

      it("refuses a string anywhere below a key that contains a secret's name, in a list or an object", async () => {
         await refused(
            { api_tokens: [`${SECRET}-a`] },
            "api_tokens[0]",
            "list of strings",
         );
         await refused(
            { stripe_api_key: { live: `sk_live_${SECRET}` } },
            "stripe_api_key.live",
            "object",
         );
         await refused(
            { api_tokens: [{ value: `${SECRET}-b` }] },
            "api_tokens[0].value",
            "list of objects",
         );
         await refused(
            { accounts: { github_token: [[`${SECRET}-c`]] } },
            "accounts.github_token[0][0]",
            "nested lists",
         );
      });

      it("refuses a header whose name is a credential's, whether sent as an object or a pair, and an Authorization value under any key", async () => {
         await refused(
            { headers: [{ name: "X-Api-Key", value: `${SECRET}-d` }] },
            "headers[0].value",
            "name and value",
         );
         await refused(
            { headers: [{ header: "X-Api-Key", value: `${SECRET}-e` }] },
            "headers[0].value",
            "header and value",
         );
         await refused(
            { params: [{ key: "access_token", value: `${SECRET}-f` }] },
            "params[0].value",
            "key and value",
         );
         await refused(
            { headers: [["X-Api-Key", `${SECRET}-g`]] },
            "headers[0][1]",
            "pair",
         );
         await refused(
            { params: [{ Key: "api_key", Value: `${SECRET}-h` }] },
            "params[0].Value",
            "capitalised key and value",
         );
         await refused(
            { headers: [{ Name: "X-Api-Key", Value: `${SECRET}-i` }] },
            "headers[0].Value",
            "capitalised name and value",
         );
         await refused(
            { x: { name: "X-Api-Key", Value: `${SECRET}-j` } },
            "x.Value",
            "lower name, capitalised value",
         );
         await refused(
            { headers: [["X-Api-Key", { v: `${SECRET}-k` }]] },
            "headers[0][1].v",
            "pair holding an object",
         );
         await refused(
            { headers: [["X-Api-Key", [`${SECRET}-l`]]] },
            "headers[0][1][0]",
            "pair holding a list",
         );
         await refused(
            { auth: ["X-Api-Key", `${SECRET}-m`] },
            "auth[1]",
            "hyphenated pair outside a list",
         );
         await refused(
            { headers: ["Authorization", `${SECRET}-s`] },
            "headers[1]",
            "a credential's exact name under a headers key",
         );
         await refused(
            { auth_header: ["Authorization", `${SECRET}-n`] },
            "auth_header[1]",
            "pair outside a list",
         );
         await refused(
            { x: { header_name: "X-Api-Key", header_value: `${SECRET}-o` } },
            "x.header_value",
            "header_name and header_value",
         );
         await refused(
            { x: { param: "api_key", value: `${SECRET}-p` } },
            "x.value",
            "param and value",
         );
         await refused(
            { x: { name: "X-Api-Key", val: `${SECRET}-q` } },
            "x.val",
            "name and val",
         );
         await refused(
            { x: { KEY: "api_key", VALUE: `${SECRET}-r` } },
            "x.VALUE",
            "key and value in capitals",
         );
         await refused(
            { header_value: `Basic ${SECRET}` },
            "header_value",
            "basic scheme",
         );
         await refused(
            { header_value: `bearer ${SECRET}` },
            "header_value",
            "bearer scheme",
         );
      });

      it("allows a header whose name is not a credential's, and a value that is not a string", async () => {
         const current = await openStore();
         await add(current, [
            {
               ...twilio(),
               settings: {
                  headers: [
                     { name: "Accept", value: "application/json" },
                     ["Accept", "application/json"],
                     { name: "X-Api-Key", value: 5 },
                  ],
                  note: "basic setup",
               },
            },
         ]);
         expect(await syncNames(current)).toEqual(["twilio"]);
      });

      it("allows a list of two names that merely holds a credential's name, and prose that opens with an Authorization scheme", async () => {
         const current = await openStore();
         await add(current, [
            {
               ...twilio(),
               settings: {
                  exclude_columns: ["password_hash", "email"],
                  csv_header: ["password_hash", "email"],
                  filters: [{ field: "token_count", op: "gt", value: "5" }],
                  drop: ["password", "email"],
                  columns: {
                     password_hash: { data_type: "text" },
                     token_count: { data_type: "bigint" },
                  },
                  token_url: "https://example.test/oauth/token",
                  access_token_url: "https://example.test/oauth/access",
                  sasl_mechanisms: "PLAIN",
                  endpoints: ["tokens", "users"],
                  resources: ["passengers", "flights"],
                  plan: "Basic annually",
                  auth_label: "Basic authentication",
                  email_mode: "Digest notifications",
                  flow: "Token exchange",
               },
            },
         ]);
         expect(await syncNames(current)).toEqual(["twilio"]);
      });

      it("allows a value that is not a string under such a key, and one that merely holds the letters", async () => {
         const current = await openStore();
         await add(current, [
            {
               ...twilio(),
               settings: {
                  bypass_cache: true,
                  pass_count: 3,
                  tokens_per_page: 50,
                  passthrough: null,
                  nested: { bypass_cache: false },
                  api_tokens: [1, 2],
                  credentials: { token_type: "bearer" },
               },
            },
         ]);
         expect(await syncNames(current)).toEqual(["twilio"]);
      });

      it("allows the harmless compounds that contain a secret's name, listed one by one", async () => {
         const current = await openStore();
         await add(current, [
            {
               ...twilio(),
               settings: {
                  auth: { token_type: "bearer" },
                  max_tokens: "100",
                  sasl_mechanism: "PLAIN",
                  cookie_domain: "x.com",
                  tokenizer: "bpe",
                  compass_mode: "north-east",
                  bypass_cache: true,
                  "bypass.cache": "no",
                  passthrough: false,
                  bypass: true,
                  bypass_ssl: "no",
                  passenger_type: "adult",
                  cookie_name: "sid",
                  token_location: "header",
                  api_key_location: "query",
                  api_key_in: "header",
                  credential_type: "oauth",
                  authorization_type: "basic",
                  private_key_format: "pem",
                  url: "https://example.test/data.csv",
                  bucket: "s3://acme-lake/raw/",
               },
            },
         ]);
         expect(await syncNames(current)).toEqual(["twilio"]);
      });

      it("refuses a string of any length under a key that contains a secret's name, with or without a separator, and says how to allow a harmless key", async () => {
         await refused({ dbpassword: "hunter2" }, "dbpassword", "joined");
         await refused({ "stripe.api.key": "x" }, "stripe.api.key", "dotted");
         await refused({ "private.key": "x" }, "private.key", "dotted name");
         await refused({ "api key": "x" }, "api key", "spaced");
         await refused({ sas_url: "https://a.b/c" }, "sas_url", "sas url");
         await refused({ connection_string: "x" }, "connection_string", "dsn");
         await refused({ bypass_password: "x" }, "bypass_password", "bypass");
         await refused({ bypass_auth: "x" }, "bypass_auth", "bypass auth");
         await refused({ bypass: "x" }, "bypass", "bare bypass");
         await refused({ passthrough: "x" }, "passthrough", "passthrough");
         await refused({ db_password: "x" }, "db_password", "short");
         await refused({ apitoken: "abc" }, "apitoken", "joined token");
         await refused(
            { stripe_api_key: "sk_live_long" },
            "stripe_api_key",
            "long",
         );
         await refused({ "stripe-api-key": SECRET }, "stripe-api-key", "kebab");
         await refused({ stripeApiKey: SECRET }, "stripeApiKey", "camel");
         const current = await openStore();
         const error = await add(current, [
            { ...twilio(), settings: { db_password: "x" } },
         ]).catch((e: Error) => e);
         expect(String(error)).toContain("is treated as a credential");
         expect(String(error)).toContain("Put it in `secrets`");
         expect(String(error)).toContain("file an issue");
         expect(String(error)).not.toContain("HARMLESS_KEYS");
      });

      it("refuses a string that redaction would change, under any key", async () => {
         await refused(
            { header: `Authorization: Bearer ${SECRET}0123456789abcdef` },
            "header",
            "bearer",
         );
         await refused({ dsn: `password=${SECRET} host=db` }, "dsn", "keyword");
         await refused(
            { options: [{ url: `postgres://u:${SECRET}@db.test/app` }] },
            "options[0].url",
            "userinfo",
         );
      });

      it("refuses a connection string with userinfo and no scheme, which reads as a URL scheme", async () => {
         await refused(
            { host: `admin:${SECRET}@db.example.com:5432` },
            "host",
            "user:pass@host:port",
         );
         await refused(
            { servers: [`root:${SECRET}@10.0.0.1`] },
            "servers[0]",
            "in a list",
         );
         await refused(
            { host: `admin:${SECRET}/def+ghi1@db.example.com` },
            "host",
            "a slash in the password",
         );
         await refused(
            { host: `admin:${SECRET}@db.example.com/x,https://y` },
            "host",
            "a scheme later in the value",
         );
         await refused(
            { host: ` admin:${SECRET}@db.example.com ` },
            "host",
            "surrounding whitespace",
         );
         await refused(
            { host: `a:${SECRET}@db.example.com` },
            "host",
            "a one-letter user",
         );
      });

      it("refuses a token under an OAuth endpoint's key, which is harmless only as an http(s) URL", async () => {
         await refused(
            { access_token_url: `${SECRET}abc` },
            "access_token_url",
            "not a URL",
         );
         await refused(
            { token_url: { v: `${SECRET}def` } },
            "token_url.v",
            "below the key",
         );
      });

      it("refuses a column hint that is itself a credential's name", async () => {
         await refused(
            { columns: { api_key: "x" } },
            "columns.api_key",
            "column named api_key",
         );
      });

      it("refuses an Authorization scheme value that looks like a token, trimmed", async () => {
         await refused(
            { note: ` Basic ${SECRET}abcdEfgh ` },
            "note",
            "padded basic",
         );
         await refused({ note: `Token ${SECRET}` }, "note", "token scheme");
         await refused({ note: "Digest abcdEfghij" }, "note", "mixed case");
      });

      it("allows ordinary strings, a plain URL and a storage location", async () => {
         const current = await openStore();
         await add(current, [
            {
               ...twilio(),
               settings: {
                  start_date: "2024-01-01",
                  note: "why? because",
                  url: "https://example.test/data.csv",
                  bucket: "s3://acme-lake/raw/",
                  filter: "status: open",
                  contact: "mailto:ops@example.com",
                  image: "postgres:16@sha256:abcdef0123",
                  path: "C:/exports/orders@2024-01.csv",
                  backslash_path: "C:\\exports\\orders@2024-01.csv",
               },
            },
         ]);
         expect(await syncNames(current)).toEqual(["twilio"]);
      });
   });

   describe("a settings value that is a URL with a query string or userinfo", () => {
      const token = `${SECRET}-in-a-query`;

      it("is refused on a push, naming the key and pointing to secrets, never quoting the value", async () => {
         const current = await openStore();
         for (const [settings, key] of [
            [{ url: `https://example.test/data.csv?token=${token}` }, "url"],
            [
               { source: { href: `s3://bucket/key?sig=${token}` } },
               "source.href",
            ],
            [
               { feeds: [`https://ok.test/a`, `https://x.test/b?k=${token}`] },
               "feeds[1]",
            ],
            [{ url: `https://user:${token}@example.test/data.csv` }, "url"],
            [{ url: `https://${token}@example.test/data.csv` }, "url"],
            [{ url: `https://example.test/cb#access_token=${token}` }, "url"],
         ] as const) {
            const error = await add(current, [{ ...twilio(), settings }]).catch(
               (e: Error) => e,
            );
            expect(String(error)).toContain(`its key "${key}"`);
            expect(String(error)).toContain("Put it in `secrets`");
            expect(String(error)).not.toContain(token);
         }
         expect(await syncNames(current)).toEqual([]);
      });

      it("is refused on a write to an existing environment", async () => {
         const current = await openStore();
         await add(current, [twilio()]);
         await expect(
            push(current, [
               { ...twilio(), settings: { url: `https://x.test/?t=${token}` } },
            ]),
         ).rejects.toThrow(/its key "url"/);
         expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
      });

      it("allows a URL with no query, a path, and text that only holds a question mark", async () => {
         const current = await openStore();
         await add(current, [
            {
               ...twilio(),
               settings: {
                  url: "https://example.test/data.csv",
                  note: "why? because",
                  path: "reports/q?",
                  atSign: "mail me at a@b.test",
               },
            },
         ]);
         expect(await syncNames(current)).toEqual(["twilio"]);
      });
   });

   describe("a push that names the syncs again", () => {
      it("keeps the secrets of an entry that sends none", async () => {
         const current = await openStore();
         await add(current, [twilio()]);
         await push(current, [
            {
               name: "twilio",
               source: "builtin:twilio",
               package: "shop",
               settings: { a: 1 },
            },
         ]);
         const synced = await current.syncs.get(ENV, "twilio");
         expect(synced?.secrets).toEqual({ account_sid: SECRET });
         expect(synced?.settings).toEqual({ a: 1 });
      });

      it("replaces a secret that is sent, and keeps the others", async () => {
         const current = await openStore();
         await add(current, [
            twilio({ account_sid: SECRET, auth_token: "tok-1-secret" }),
         ]);
         await push(current, [twilio({ auth_token: "tok-2-secret" })]);
         expect(await secretsOf(current)).toEqual({
            account_sid: SECRET,
            auth_token: "tok-2-secret",
         });
      });

      it("keeps the secrets of an entry that sends an empty object", async () => {
         const current = await openStore();
         await add(current, [twilio()]);
         await push(current, [twilio({})]);
         expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
      });

      it("clears a secret sent empty, and all of them sent null", async () => {
         const current = await openStore();
         await add(current, [
            twilio({ account_sid: SECRET, auth_token: "tok-1-secret" }),
         ]);
         await push(current, [twilio({ auth_token: "" })]);
         expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
         await push(current, [twilio(null)]);
         expect(await secretsOf(current)).toEqual({});
      });

      it("removes a sync the list leaves out", async () => {
         const current = await openStore();
         await add(current, [
            twilio(),
            { name: "hubspot", source: "builtin:hubspot", package: "shop" },
         ]);
         await push(current, [twilio()]);
         expect(await syncNames(current)).toEqual(["twilio"]);
         await push(current, []);
         expect(await current.syncs.list(ENV)).toEqual([]);
      });

      it("deletes the secrets of a sync it removes: the row is gone, and a sync of that name later starts with none", async () => {
         const current = await openStore();
         await add(current, [twilio()]);
         const secretRows = () =>
            current.storageManager
               .getDuckDbConnection()
               .all("SELECT ref FROM secrets WHERE ref LIKE 'syncs/%'");
         expect(await secretRows()).toHaveLength(1);
         await push(current, []);
         const rows = await current.storageManager
            .getDuckDbConnection()
            .all<{ n: number }>("SELECT count(*) AS n FROM syncs");
         expect(Number(rows[0].n)).toBe(0);
         expect(await secretRows()).toEqual([]);
         await push(current, [twilio(null)]);
         expect(await secretsOf(current)).toEqual({});
      });
   });

   it("lands a push's syncs when it carries syncs, connections or storage destinations, and a load always", async () => {
      const current = await openStore();
      const land = spyOn(
         Environment.prototype,
         "landSyncs",
      ).mockResolvedValue();
      try {
         await add(current, [twilio()]);
         expect(land).toHaveBeenCalledTimes(1);
         expect(land.mock.calls[0][0]).toEqual(["twilio"]);
         expect(land.mock.calls[0][1]).toEqual({ reopen: true });

         // A host re-pushing what it already pushed lands again, so a landing that failed is retried; the environment's receipts keep that from touching a catalog it has landed in.
         await push(current, [twilio()]);
         await push(current, [twilio({ account_sid: "rotated-secret" })]);
         expect(land).toHaveBeenCalledTimes(3);
         expect(land.mock.calls[1]).toEqual([["twilio"], { reopen: false }]);
         expect(land.mock.calls[2]).toEqual([["twilio"], { reopen: false }]);

         // A write that carries no syncs and brings no landing pair touches nothing.
         await current.updateEnvironment(ENV, {
            name: ENV,
            readme: "notes",
         } as never);
         expect(land).toHaveBeenCalledTimes(3);

         await push(current, [
            twilio(),
            { name: "hubspot", source: "builtin:hubspot", package: "shop" },
         ]);
         expect(land).toHaveBeenCalledTimes(4);
         expect(land.mock.calls[3][0]).toEqual(["hubspot", "twilio"]);
         expect(land.mock.calls[3][1]).toEqual({ reopen: true });

         // A connection in the push may list a sync's schema: lands, with no reopen of its own.
         await current.updateEnvironment(ENV, {
            name: ENV,
            connections: [lake()],
         } as never);
         expect(land).toHaveBeenCalledTimes(5);
         expect(land.mock.calls[4][1]).toEqual({ reopen: false });

         // A storage destination in the push may be the landing pair's other half.
         await current.updateEnvironment(ENV, {
            name: ENV,
            storageDestinations: [
               {
                  name: "dest",
                  type: "ducklake",
                  ducklakeConnection: {
                     catalog: {
                        postgresConnection: {
                           host: "catalog.internal",
                           databaseName: "d",
                        },
                     },
                     storage: { bucketUrl: "gs://bucket/dest" },
                     destinationSchema: "extracts",
                  },
               },
            ],
         } as never);
         expect(land).toHaveBeenCalledTimes(6);
         expect(land.mock.calls[5][1]).toEqual({ reopen: false });

         // The restart's own landing: the spy is cleared first.
         land.mockClear();
         const second = await restart();
         expect(land).toHaveBeenCalledTimes(1);
         expect(land.mock.calls[0][0]).toEqual(["hubspot", "twilio"]);
         expect(await syncNames(second)).toEqual(["hubspot", "twilio"]);
      } finally {
         land.mockRestore();
      }
   });

   it("stores the syncs of a create that names a loaded environment again, and keeps them when it carries none", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const stripe = {
         name: "stripe",
         source: "builtin:stripe",
         package: "shop",
      };
      await current.addEnvironment({
         name: ENV,
         connections: [lake()],
         syncs: [twilio(), stripe],
      } as never);
      expect(await syncNames(current)).toEqual(["stripe", "twilio"]);
      expect(
         current
            .getLoadedEnvironments()
            .find((e) => e.getEnvironmentName() === ENV)!
            .syncs()
            .toSorted(),
      ).toEqual(["stripe", "twilio"]);
      await current.addEnvironment({
         name: ENV,
         connections: [lake()],
      } as never);
      expect(await syncNames(current)).toEqual(["stripe", "twilio"]);
   });

   it("keeps the syncs when the push carries no list", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      await current.updateEnvironment(ENV, {
         name: ENV,
         connections: [lake()],
      } as never);
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
   });

   it("a push of syncs alone does not change a connection", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const env = await current.getEnvironment(parseEnvironmentName(ENV));
      const before = structuredClone(env.listApiConnections());
      const rowBefore = (await connectionRows(current))[0].config;

      await push(current, [
         twilio({ auth_token: "tok-secret" }),
         { name: "hubspot", source: "builtin:h", package: "shop" },
      ]);

      const after = (
         await current.getEnvironment(parseEnvironmentName(ENV))
      ).listApiConnections();
      expect(changedConnectionNames(before, after).size).toBe(0);
      expect((await connectionRows(current))[0].config).toBe(rowBefore);
      expect(await syncNames(current)).toEqual(["hubspot", "twilio"]);
   });

   it("a push of a connection alone does not change the syncs", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      await current.updateEnvironment(ENV, {
         name: ENV,
         connections: [
            { ...lake(), postgresConnection: { host: "elsewhere" } },
         ],
      } as never);
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
   });

   it("a push whose syncs do not save changes neither its connections nor its syncs, and the same push then lands both", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const env = await current.getEnvironment(parseEnvironmentName(ENV));
      const before = structuredClone(env.listApiConnections());
      const rowBefore = await connectionRows(current);
      const body = {
         name: ENV,
         connections: [
            { ...lake(), postgresConnection: { host: "elsewhere" } },
            lake("second"),
         ],
         syncs: [twilio({ account_sid: "ROTATED-1" })],
      } as never;
      const repository = current.storageManager.getRepository();
      const inject = failSyncsStep(repository);
      try {
         await expect(current.updateEnvironment(ENV, body)).rejects.toThrow();
      } finally {
         inject.mockRestore();
      }
      expect(await connectionRows(current)).toEqual(rowBefore);
      expect(
         changedConnectionNames(
            before,
            (
               await current.getEnvironment(parseEnvironmentName(ENV))
            ).listApiConnections(),
         ).size,
      ).toBe(0);
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });

      await current.updateEnvironment(ENV, body);
      expect((await connectionRows(current)).map((r) => r.name)).toEqual([
         "lake",
         "second",
      ]);
      expect(await secretsOf(current)).toEqual({ account_sid: "ROTATED-1" });
   });

   it("a push of syncs alone whose store write fails answers a ConnectionSaveError and changes nothing, and the same push then lands", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const repository = current.storageManager.getRepository();
      const inject = failSyncsStep(repository);
      try {
         await expect(
            push(current, [twilio({ account_sid: "ROTATED-1" })]),
         ).rejects.toBeInstanceOf(ConnectionSaveError);
      } finally {
         inject.mockRestore();
      }
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
      await push(current, [twilio({ account_sid: "ROTATED-1" })]);
      expect(await secretsOf(current)).toEqual({ account_sid: "ROTATED-1" });
   });

   it("an echo planned before another push rotated a secret does not undo the rotation when it applies: apply merges against what it reads", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const rotated = "ROTATED-1";
      const echo = await current.syncs.plan(ENV, [
         { name: "twilio", source: "builtin:twilio", package: "shop" },
      ]);
      const rotation = await current.syncs.plan(ENV, [
         twilio({ account_sid: rotated }),
      ]);
      await current.syncs.apply(ENV, rotation);
      await current.syncs.apply(ENV, echo);
      expect(await secretsOf(current)).toEqual({ account_sid: rotated });
   });

   it("plans a push against what the push ahead of it stored: a bare entry for a sync that push adds is accepted", async () => {
      const current = await openStore();
      await add(current);
      const results = await Promise.allSettled([
         push(current, [twilio()]),
         push(current, [{ name: "twilio" }]),
      ]);
      expect(results.map((r) => r.status)).toEqual(["fulfilled", "fulfilled"]);
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
   });

   it("warns, and stores nothing, for syncs of an environment with no row", async () => {
      const current = await openStore();
      const plan = await current.syncs.plan("ghost_env", [twilio()]);
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => logger) as never,
      );
      try {
         await current.syncs.apply("ghost_env", plan);
         const lines = warn.mock.calls.filter((args) =>
            mentions(args, "ghost_env"),
         );
         expect(lines).toHaveLength(1);
         expect(JSON.stringify(lines)).not.toContain(SECRET);
      } finally {
         warn.mockRestore();
      }
      expect(await current.syncs.list("ghost_env")).toEqual([]);
   });
});

describe("a sync and the connections are independent", () => {
   it("a push that removes a connection leaves the syncs", async () => {
      const current = await openStore();
      await add(current, [twilio()], [lake(), lake("other")]);
      await current.updateEnvironment(ENV, {
         name: ENV,
         connections: [lake("other")],
      } as never);
      expect(await syncNames(current)).toEqual(["twilio"]);
   });

   it("deleting a connection leaves the syncs, and a connection made again sees them", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const controller = new ConnectionController(current);
      await controller.deleteConnection(ENV, "lake");
      expect(await syncNames(current)).toEqual(["twilio"]);
      expect(await connectionRows(current)).toEqual([]);
      await controller.addConnection(ENV, "lake", lake() as never);
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
   });

   it("a connection carries no syncs: the connection routes and an environment's connection entries refuse them", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const app = routes(current);
      const read = await request(app).get(
         `/api/v0/environments/${ENV}/connections/lake`,
      );
      expect(read.status).toBe(200);
      expect(read.body).not.toHaveProperty("syncs");
      const nested = [twilio({ account_sid: "NESTED-SECRET" })];
      const patched = await request(app)
         .patch(`/api/v0/environments/${ENV}/connections/lake`)
         .send({ syncs: nested });
      const created = await request(app)
         .post(`/api/v0/environments/${ENV}/connections/second`)
         .send({ ...lake("second"), syncs: nested });
      for (const answered of [patched, created]) {
         expect(answered.status).toBe(400);
         expect(answered.body.message).toContain("environment's own `syncs`");
         expect(JSON.stringify(answered.body)).not.toContain("NESTED-SECRET");
      }
      await expect(
         current.updateEnvironment(ENV, {
            name: ENV,
            connections: [{ ...lake(), syncs: nested }],
         } as never),
      ).rejects.toThrow(/Put the syncs in the environment's own `syncs`/);
      await expect(
         add(current, undefined, [{ ...lake("again"), syncs: nested }]),
      ).rejects.toThrow(/Put the syncs in the environment's own `syncs`/);
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
      for (const row of await connectionRows(current)) {
         expect(row.config).not.toContain("twilio");
      }
   });

   it("deleting the environment removes its syncs, and a new one of the name inherits none", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      await current.deleteEnvironment(ENV);
      const left = await current.storageManager
         .getDuckDbConnection()
         .all<{ n: number }>("SELECT count(*) AS n FROM syncs");
      expect(Number(left[0].n)).toBe(0);
      await add(current);
      expect(await current.syncs.list(ENV)).toEqual([]);
   });
});

describe("an entry that is not the environment carries no syncs", () => {
   const destination = (syncs: Entry[]) => ({
      name: "dest",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: { host: "catalog.internal", databaseName: "d" },
         },
         storage: { bucketUrl: "gs://bucket/dest" },
         destinationSchema: "extracts",
      },
      syncs,
   });
   const nested = () => [twilio({ account_sid: "NESTED-SECRET" })];

   it("refuses a storage destination that carries syncs, on a create and on a push, in plain words", async () => {
      const current = await openStore();
      await expect(
         current.addEnvironment({
            name: ENV,
            storageDestinations: [destination(nested())],
         } as never),
      ).rejects.toThrow(
         /Storage destination "dest" has a `syncs` list, and a storage destination holds none\. Put the syncs in the environment's own `syncs`/,
      );
      await add(current, [twilio()]);
      await expect(
         current.updateEnvironment(ENV, {
            name: ENV,
            storageDestinations: [destination(nested())],
         } as never),
      ).rejects.toThrow(/Storage destination "dest" has a `syncs` list/);
      const rows = await current.storageManager
         .getDuckDbConnection()
         .all<{ config: string }>("SELECT config FROM storage_destinations");
      expect(JSON.stringify(rows)).not.toContain("NESTED-SECRET");
      expect(rows).toEqual([]);
   });

   it("answers 400 over the route, and a connection's refusal says the same in plain words", async () => {
      const current = await openStore();
      const app = routes(current);
      const created = await request(app)
         .post("/api/v0/environments")
         .send({ name: ENV, storageDestinations: [destination(nested())] });
      expect(created.status).toBe(400);
      expect(created.body.message).toContain("environment's own `syncs`");
      expect(JSON.stringify(created.body)).not.toContain("NESTED-SECRET");
      await add(current);
      const patched = await request(app)
         .patch(`/api/v0/environments/${ENV}/connections/lake`)
         .send({ syncs: nested() });
      expect(patched.status).toBe(400);
      expect(patched.body.message).toBe(
         'Connection "lake" has a `syncs` list, and a connection holds none. Put the syncs in the environment\'s own `syncs`, beside `connections`.',
      );
   });
});

describe("a sync entry in a push merges into its stored sync, as a connection entry does", () => {
   const read = async (current: EnvironmentStore) =>
      (await current.syncs.get(ENV, "twilio"))!;
   const seeded = () => twilio({ account_sid: SECRET });

   it("keeps the settings and the source an entry omits, and moves nothing", async () => {
      const current = await openStore();
      await add(current, [seeded()]);
      await push(current, [
         { name: "twilio", secrets: { account_sid: SECRET } },
      ]);
      const kept = await read(current);
      expect([kept.source, kept.settings]).toEqual([
         "builtin:twilio",
         { start_date: "2024-01-01" },
      ]);
   });

   it("keeps the sync whole for an entry that is exactly {name}, secrets included", async () => {
      const current = await openStore();
      await add(current, [
         seeded(),
         { name: "hubspot", source: "builtin:h", package: "shop" },
      ]);
      await push(current, [{ name: "twilio" }, { name: "hubspot" }]);
      const after = await read(current);
      expect(after).toMatchObject({
         source: "builtin:twilio",
         package: "shop",
         settings: { start_date: "2024-01-01" },
         secrets: { account_sid: SECRET },
      });
      expect(await syncNames(current)).toEqual(["hubspot", "twilio"]);
   });

   it("refuses a new sync with no source, naming it, and changes nothing", async () => {
      const current = await openStore();
      await add(current, [seeded()]);
      await expect(
         push(current, [{ name: "twilio" }, { name: "fresh", settings: {} }]),
      ).rejects.toThrow(/Sync "fresh" is new, and needs a `source`/);
      await expect(
         current.addEnvironment({
            name: "fresh_env",
            syncs: [{ name: "fresh" }],
         } as never),
      ).rejects.toThrow(/needs a `source`/);
      expect(await syncNames(current)).toEqual(["twilio"]);
   });

   it("clears settings sent null", async () => {
      const current = await openStore();
      await add(current, [seeded()]);
      await push(current, [twilio(undefined, { settings: null })]);
      const cleared = await read(current);
      expect(cleared.settings).toEqual({});
      expect(cleared.secrets).toEqual({ account_sid: SECRET });
   });
});

describe("a sync's source and package", () => {
   it("accepts a push that names another source: the stored sync takes it, with none of its stored secrets", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      await push(current, [
         {
            name: "twilio",
            source: "builtin:stripe",
            package: "shop",
            settings: { start_date: "2024-01-01" },
         },
      ]);
      const stored = await current.syncs.get(ENV, "twilio");
      expect(stored?.source).toBe("builtin:stripe");
      expect(stored?.secrets).toEqual({});
      expect(stored?.settings).toEqual({ start_date: "2024-01-01" });
   });

   it("keeps what a changed source's entry sends again, and drops the rest of the stored secrets", async () => {
      const current = await openStore();
      await add(current, [
         twilio({ account_sid: SECRET, auth_token: "tok-1-secret" }),
      ]);
      await push(current, [
         {
            name: "twilio",
            source: "builtin:stripe",
            package: "shop",
            secrets: { api_key: "key-for-stripe" },
         },
      ]);
      expect(await secretsOf(current)).toEqual({ api_key: "key-for-stripe" });
   });

   it("keeps the secrets of an entry that names the source it already has, or is exactly {name}", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      await push(current, [
         { name: "twilio", source: "builtin:twilio", package: "shop" },
      ]);
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
      await push(current, [{ name: "twilio" }]);
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
   });

   it("takes another source from the config file at a load, as from a push", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      await current.addEnvironment(
         {
            name: ENV,
            connections: [lake()],
            syncs: [{ ...twilio(), source: "builtin:stripe", package: "shop" }],
         } as never,
         true,
      );
      expect((await current.syncs.get(ENV, "twilio"))?.source).toBe(
         "builtin:stripe",
      );
      expect(await syncNames(current)).toEqual(["twilio"]);
   });

   it("requires a package on a new sync, as a 400 on a push and a refusal at a config load", async () => {
      const current = await openStore();
      const noPackage = { name: "fresh", source: "builtin:url" };
      for (const entry of [
         noPackage,
         { ...noPackage, package: "" },
         { ...noPackage, package: "  " },
         { ...noPackage, package: null },
         { ...noPackage, package: "../x" },
         { ...noPackage, package: 7 },
      ]) {
         await expect(add(current, [entry])).rejects.toThrow(/package/);
      }
      await add(current, [twilio()]);
      await expect(push(current, [twilio(), noPackage])).rejects.toThrow(
         /Sync "fresh" is new, and needs a `package`/,
      );
      await expect(
         current.addEnvironment(
            {
               name: "cfg_env",
               connections: [lake()],
               syncs: [noPackage],
            } as never,
            true,
         ),
      ).rejects.toThrow(/needs a `package`/);
      expect(await syncNames(current)).toEqual(["twilio"]);
   });

   it("keeps the package of an entry that leaves it out, takes a changed one, and shows it on a read", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      await push(current, [{ name: "twilio" }]);
      expect((await current.syncs.get(ENV, "twilio"))?.package).toBe("shop");
      await push(current, [
         { name: "twilio", settings: { start_date: "2024-01-01" } },
      ]);
      expect((await current.syncs.get(ENV, "twilio"))?.package).toBe("shop");
      await push(current, [{ name: "twilio", package: "billing" }]);
      expect((await current.syncs.get(ENV, "twilio"))?.package).toBe("billing");
      const read = await current.serializeEnvironment(
         await current.getEnvironment(parseEnvironmentName(ENV)),
      );
      expect(read.syncs?.[0]).toMatchObject({
         name: "twilio",
         package: "billing",
      });
      // A read sent back round-trips, package included.
      await push(current, read.syncs as Entry[]);
      expect((await current.syncs.get(ENV, "twilio"))?.package).toBe("billing");
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
   });

   it("refuses a request POST for an environment that failed to load, before it changes anything", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const internals = current as unknown as {
         environments: Map<string, unknown>;
         failedEnvironments: Map<string, string>;
      };
      internals.environments.delete(ENV);
      internals.failedEnvironments.set(ENV, "failed to load");
      await expect(
         current.addEnvironment({
            name: ENV,
            connections: [lake("added")],
            syncs: [{ name: "fresh", source: "builtin:url" }],
         } as never),
      ).rejects.toThrow(/needs a `package`/);
      expect(internals.environments.has(ENV)).toBe(false);
      expect((await connectionRows(current)).map((row) => row.name)).toEqual([
         "lake",
      ]);
      expect(await syncNames(current)).toEqual(["twilio"]);
   });
});

describe("a sync's secrets and fields", () => {
   const read = async (current: EnvironmentStore) =>
      (await current.syncs.get(ENV, "twilio"))!;

   it("is no field of a sync: a write naming it is refused", async () => {
      const current = await openStore();
      await expect(
         add(current, [twilio({ account_sid: SECRET }, { configEtag: "t1" })]),
      ).rejects.toThrow(/configEtag/);
   });

   it("compares secrets as stored: an empty secret on a sync that has none stores nothing", async () => {
      const current = await openStore();
      await add(current, [twilio(null)]);
      await push(current, [twilio({ account_sid: "" })]);
      expect((await read(current)).secrets).toEqual({});
   });
});

describe("a sync's source is a built-in or a file named without a path, checked for its shape alone", () => {
   const refused = [
      "/etc/cron.d/x.py:f",
      "../x.py:f",
      "sub/orders.py:source",
      "C:\\x\\orders.py:source",
      "orders.py",
      "orders:source",
      "builtin:../x",
      "builtin:Url",
      "x..py:f",
   ];
   const sourcesDir = { PUBLISHER_SYNC_SOURCES_DIR: "/ops/sources" };

   for (const env of [{}, sourcesDir]) {
      const label = Object.keys(env).length === 0 ? "unset" : "set";
      it(`refuses a path on an environment push, with sync.sourcesDir ${label}`, async () => {
         const current = await openStore(env);
         for (const source of refused) {
            await expect(
               add(current, [{ name: "orders", source }]),
            ).rejects.toThrow(/`source`.*must be `builtin:<name>`/);
         }
         expect(await connectionRows(current)).toEqual([]);
         await add(current);
         for (const source of refused) {
            await expect(
               push(current, [{ name: "orders", source }]),
            ).rejects.toThrow(/`source`.*must be `builtin:<name>`/);
         }
         expect(await current.syncs.get(ENV, "orders")).toBeNull();
      });
   }

   it("accepts a built-in with sync.sourcesDir unset", async () => {
      const current = await openStore();
      await add(current, [
         { name: "orders", source: "builtin:url", package: "shop" },
      ]);
      expect((await current.syncs.get(ENV, "orders"))?.source).toBe(
         "builtin:url",
      );
   });

   for (const env of [{}, sourcesDir]) {
      const label = Object.keys(env).length === 0 ? "unset" : "set";
      it(`accepts a file source on a create, a push and a config load, with sync.sourcesDir ${label}, and warns of nothing`, async () => {
         const current = await openStore(env);
         const sync = {
            name: "orders",
            source: "orders.py:source",
            package: "shop",
         };
         const warn = spyOn(logger, "warn").mockImplementation(
            (() => logger) as never,
         );
         try {
            await add(current, [sync]);
            expect((await current.syncs.get(ENV, "orders"))?.source).toBe(
               "orders.py:source",
            );
            await push(current, [{ ...sync, source: "other.py:source" }]);
            expect((await current.syncs.get(ENV, "orders"))?.source).toBe(
               "other.py:source",
            );
            await current.addEnvironment(
               { name: "booted", connections: [lake()], syncs: [sync] },
               true,
            );
            expect(
               warn.mock.calls.filter((args) =>
                  mentions(args, "sync.sourcesDir"),
               ),
            ).toEqual([]);
         } finally {
            warn.mockRestore();
         }
      });
   }

   it("refuses a path at boot too: the shape check runs on every path", async () => {
      const current = await openStore();
      await expect(
         current.addEnvironment(
            {
               name: "other",
               connections: [lake()],
               syncs: [
                  { name: "orders", source: "../x.py:f", package: "shop" },
               ],
            },
            true,
         ),
      ).rejects.toThrow(/must be `builtin:<name>`/);
   });
});

describe("the environment's public view of its syncs", () => {
   const view = async (current: EnvironmentStore) =>
      (
         await current.serializeEnvironment(
            await current.getEnvironment(parseEnvironmentName(ENV)),
         )
      ).syncs;

   it("omits secrets and lists them in withheldFields", async () => {
      const current = await openStore();
      await add(current, [
         twilio({ account_sid: SECRET, auth_token: "tok-1-secret" }),
      ]);
      const read = await view(current);
      expect(read).toEqual([
         {
            name: "twilio",
            source: "builtin:twilio",
            package: "shop",
            settings: { start_date: "2024-01-01" },
            withheldFields: ["secrets.account_sid", "secrets.auth_token"],
         },
      ]);
      expect(JSON.stringify(read)).not.toContain(SECRET);
      const env = await current.serializeEnvironment(
         await current.getEnvironment(parseEnvironmentName(ENV)),
      );
      expect(env.connections?.[0]).not.toHaveProperty("syncs");
   });

   it("shows an environment with none as an empty list", async () => {
      const current = await openStore();
      await add(current);
      expect(await view(current)).toEqual([]);
   });

   it("round-trips: what a read returns, sent back, keeps the secrets", async () => {
      const current = await openStore();
      await add(current, [twilio(undefined)]);
      await push(current, (await view(current)) as Entry[]);
      const after = await current.syncs.get(ENV, "twilio");
      expect(after?.secrets).toEqual({ account_sid: SECRET });
   });
});

describe("the legacy /projects alias answers an environment's syncs as the environment routes do", () => {
   it("on a create, a read and a push, without their secrets", async () => {
      const current = await openStore();
      const app = routes(current);
      const shown = [
         {
            name: "twilio",
            source: "builtin:twilio",
            package: "shop",
            settings: { start_date: "2024-01-01" },
            withheldFields: ["secrets.account_sid"],
         },
      ];
      const created = await request(app)
         .post("/api/v0/projects")
         .send({ name: ENV, connections: [lake()], syncs: [twilio()] });
      expect(created.status).toBe(200);
      expect(created.body.syncs).toEqual(shown);
      const read = await request(app).get(`/api/v0/projects/${ENV}`);
      expect(read.body.syncs).toEqual(shown);
      const patched = await request(app)
         .patch(`/api/v0/projects/${ENV}`)
         .send({ name: ENV, syncs: [{ name: "twilio" }] });
      expect(patched.status).toBe(200);
      expect(patched.body.syncs).toEqual(shown);
      expect(
         JSON.stringify([created.body, read.body, patched.body]),
      ).not.toContain(SECRET);
   });
});

describe("a sync's secret never reaches a log or a response", () => {
   const levels = ["debug", "info", "warn", "error"] as const;

   it("under any key name, over the environment routes, at debug level", async () => {
      const current = await openStore();
      const app = routes(current);
      const seen: unknown[][] = [];
      const spies = levels.map((level) =>
         spyOn(logger, level).mockImplementation(((...args: unknown[]) => {
            seen.push(args);
            return logger;
         }) as never),
      );
      const previous = logger.level;
      logger.level = "debug";
      const responses: string[] = [];
      try {
         const secrets = {
            account_sid: SECRET,
            "weird key!": SECRET,
            x: SECRET,
         };
         const body = {
            name: ENV,
            connections: [lake()],
            syncs: [twilio(secrets)],
         };
         const created = await request(app)
            .post("/api/v0/environments")
            .send(body);
         responses.push(JSON.stringify(created.body));
         const patched = await request(app)
            .patch(`/api/v0/environments/${ENV}`)
            .send({ name: ENV, syncs: [twilio({ x: SECRET })] });
         responses.push(JSON.stringify(patched.body));
         const shown = [
            {
               name: "twilio",
               source: "builtin:twilio",
               package: "shop",
               settings: { start_date: "2024-01-01" },
               withheldFields: [
                  "secrets.account_sid",
                  "secrets.weird key!",
                  "secrets.x",
               ],
            },
         ];
         expect(created.status).toBe(200);
         expect(patched.status).toBe(200);
         expect(created.body.syncs).toEqual(shown);
         expect(patched.body.syncs).toEqual(shown);
         const read = await request(app).get(`/api/v0/environments/${ENV}`);
         expect(read.status).toBe(200);
         expect(read.body.syncs).toEqual(shown);
         responses.push(JSON.stringify(read.body));
         const connections = await request(app).get(
            `/api/v0/environments/${ENV}/connections`,
         );
         expect(connections.status).toBe(200);
         responses.push(JSON.stringify(connections.body));
         expect(await secretsOf(current)).toEqual({
            account_sid: SECRET,
            "weird key!": SECRET,
            x: SECRET,
         });

         // A refusal's body and its log lines too.
         const refused = await request(app)
            .patch(`/api/v0/environments/${ENV}`)
            .send({
               name: ENV,
               syncs: [{ ...twilio({ x: SECRET }), name: "Bad Name" }],
            });
         expect(refused.status).toBe(400);
         responses.push(JSON.stringify(refused.body));
      } finally {
         logger.level = previous;
         for (const spy of spies) spy.mockRestore();
      }
      expect(seen.length).toBeGreaterThan(0);
      expect(seen.filter((args) => mentions(args, SECRET))).toEqual([]);
      expect(responses.filter((r) => r.includes(SECRET))).toEqual([]);
      // The request lines were logged with the payload, so redaction was exercised.
      expect(seen.some((args) => mentions(args, "[REDACTED]"))).toBe(true);
   });
});

// One refusal of each family, and where it points. A refusal that names no sync has no `sync` slot.
const SYNC_INVALID: Array<
   [string, unknown, { name: string; field: string } | undefined]
> = [
   ["not a list", { twilio: {} }, undefined],
   ["an entry that is not an object", ["twilio"], undefined],
   [
      "a name that breaks the rule",
      [{ ...twilio(), name: "Twilio-1" }],
      { name: "Twilio-1", field: "name" },
   ],
   ["a name that is not a string", [{ ...twilio(), name: 7 }], undefined],
   [
      "a reserved name",
      [{ ...twilio(), name: "main" }],
      { name: "main", field: "name" },
   ],
   [
      "a name listed twice",
      [twilio(), twilio()],
      { name: "twilio", field: "name" },
   ],
   [
      "a field it does not define",
      [twilio({ account_sid: SECRET }, { surprise: 1 })],
      { name: "twilio", field: "surprise" },
   ],
   [
      "a package that is not a string",
      [twilio(undefined, { package: 3 })],
      { name: "twilio", field: "package" },
   ],
   [
      "a package name that is unsafe",
      [twilio(undefined, { package: "../x" })],
      { name: "twilio", field: "package" },
   ],
   [
      "a source that is not a string",
      [twilio(undefined, { source: "" })],
      { name: "twilio", field: "source" },
   ],
   [
      "a source with a path",
      [twilio(undefined, { source: "sub/orders.py:source" })],
      { name: "twilio", field: "source" },
   ],
   [
      "settings that are not an object",
      [twilio(undefined, { settings: "x" })],
      { name: "twilio", field: "settings" },
   ],
   [
      "a credential's key in settings",
      [twilio(undefined, { settings: { nested: { api_key: "x" } } })],
      { name: "twilio", field: "settings.nested.api_key" },
   ],
   [
      "a URL with a query in settings",
      [twilio(undefined, { settings: { endpoint: "https://h/p?a=1" } })],
      { name: "twilio", field: "settings.endpoint" },
   ],
   [
      "a credential-shaped settings value",
      [twilio(undefined, { settings: { note: "Bearer abc123def456" } })],
      { name: "twilio", field: "settings.note" },
   ],
   [
      "secrets that are not strings",
      [twilio({ [SECRET]: { nested: SECRET } })],
      { name: "twilio", field: "secrets" },
   ],
   [
      "a secret under a prototype's name",
      [twilio(JSON.parse(`{"__proto__": "${SECRET}"}`))],
      { name: "twilio", field: "secrets" },
   ],
   [
      "a secret that is too short",
      [twilio({ [SECRET]: "short" })],
      { name: "twilio", field: "secrets" },
   ],
   [
      "a secret a child's environment cannot carry",
      [twilio({ [SECRET]: `${SECRET}\0` })],
      { name: "twilio", field: "secrets" },
   ],
   [
      "a new sync with no source",
      [{ name: "orders", package: "shop" }],
      { name: "orders", field: "source" },
   ],
   [
      "a new sync with no package",
      [{ name: "orders", source: "builtin:url" }],
      { name: "orders", field: "package" },
   ],
];

describe("a sync's 400 names the sync and the field", () => {
   it("answers 400 SYNC_INVALID with sync, for each refusal family, on a create and on a push", async () => {
      const current = await openStore();
      const app = routes(current);
      await add(current);
      for (const [label, syncs, expected] of SYNC_INVALID) {
         for (const res of [
            await request(app)
               .post("/api/v0/environments")
               .send({ name: "fresh_env", syncs }),
            await request(app)
               .patch(`/api/v0/environments/${ENV}`)
               .send({ name: ENV, syncs }),
         ]) {
            expect(res.status, label).toBe(400);
            expect(res.body.reason, label).toBe("SYNC_INVALID");
            expect(res.body.sync, label).toEqual(expected);
            expect(res.body.details, label).toBeUndefined();
            expect(res.body.retry, label).toBe("none");
            expect(JSON.stringify(res.body), label).not.toContain(SECRET);
         }
      }
      expect(await syncNames(current)).toEqual([]);
   });

   it("names the sync and `secrets` for secrets that are over 1 MiB together, which the body limit hides over HTTP", async () => {
      const current = await openStore();
      const secrets = Object.fromEntries(
         Array.from({ length: 12 }, (_, i) => [`k${i}`, "x".repeat(100_000)]),
      );
      const error = await current.syncs
         .plan(ENV, [twilio(secrets)])
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(SyncInvalidError);
      expect((error as SyncInvalidError).at).toEqual({
         name: "twilio",
         field: "secrets",
      });
   });

   it("keeps a connection's refusal of a nested syncs list as it was: a plain 400", async () => {
      const current = await openStore();
      const res = await request(routes(current))
         .post("/api/v0/environments")
         .send({ name: ENV, connections: [{ ...lake(), syncs: [] }] });
      expect(res.status).toBe(400);
      expect(res.body.reason).toBeUndefined();
      expect(res.body.details).toBeUndefined();
   });
});

describe("?dryRun=true on an environment write", () => {
   const url = `/api/v0/environments/${ENV}`;

   /** What a write that stores or installs anything would call. */
   function spyOnWrites(current: EnvironmentStore) {
      const repository = current.storageManager.getRepository();
      const spies = {
         update: spyOn(Environment.prototype, "update"),
         create: spyOn(Environment, "create"),
         // Registers each connection with the session broker.
         build: spyOn(connectionModule, "buildEnvironmentMalloyConfig"),
         landSyncs: spyOn(Environment.prototype, "landSyncs"),
         applyChange: spyOn(repository, "applyEnvironmentChange"),
         updateSyncs: spyOn(repository, "updateSyncs"),
         install: spyOn(
            current as unknown as { loadEnvironmentIntoDisk: () => unknown },
            "loadEnvironmentIntoDisk",
         ),
         scaffold: spyOn(
            current as unknown as { scaffoldEnvironment: () => unknown },
            "scaffoldEnvironment",
         ),
      };
      installed.push(...Object.values(spies));
      return spies;
   }

   // A spy outlives its test unless restored, and would count the next test's setup writes.
   const installed: { mockRestore: () => void }[] = [];
   afterEach(() => {
      for (const spy of installed.splice(0)) spy.mockRestore();
   });

   const wrote = (spies: ReturnType<typeof spyOnWrites>) =>
      Object.entries(spies)
         .filter(([, spy]) => spy.mock.calls.length > 0)
         .map(([name]) => name);

   const environmentFolder = (name = "fresh_env") =>
      path.join(root, "server", "publisher_data", name);

   it("answers a create with the would-be environment in its public view, and stores, installs and lands nothing", async () => {
      const current = await openStore();
      const app = routes(current);
      const spies = spyOnWrites(current);
      const res = await request(app)
         .post("/api/v0/environments?dryRun=true")
         .send({
            name: "fresh_env",
            connections: [lake()],
            packages: [{ name: "shop", location: "/nowhere/shop" }],
            syncs: [
               twilio({ account_sid: SECRET, auth_token: "tok-1-secret" }),
            ],
         });
      expect(res.status).toBe(200);
      expect(res.body.name).toBe("fresh_env");
      expect(res.body.syncs).toEqual([
         {
            name: "twilio",
            source: "builtin:twilio",
            package: "shop",
            settings: { start_date: "2024-01-01" },
            withheldFields: ["secrets.account_sid", "secrets.auth_token"],
         },
      ]);
      expect(res.body.connections.map((c: Entry) => c.name)).toEqual(["lake"]);
      expect(JSON.stringify(res.body)).not.toContain(SECRET);
      expect(wrote(spies)).toEqual([]);
      expect(fs.existsSync(environmentFolder())).toBe(false);
      expect(
         (await request(app).get("/api/v0/environments/fresh_env")).status,
      ).toBe(404);
      expect(await connectionRows(current)).toEqual([]);
   });

   it("accepts a file source on a dry run with no sync.sourcesDir, as the write does, and a path is still a 400", async () => {
      const current = await openStore();
      await add(current);
      const send = (source: string) =>
         request(routes(current))
            .patch(`${url}?dryRun=true`)
            .send({
               name: ENV,
               syncs: [{ name: "orders", source, package: "shop" }],
            });
      const ok = await send("orders.py:source");
      expect(ok.status).toBe(200);
      expect(ok.body.syncs[0].source).toBe("orders.py:source");
      const bad = await send("sub/orders.py:source");
      expect(bad.status).toBe(400);
      expect(bad.body.reason).toBe("SYNC_INVALID");
      expect(bad.body.sync).toEqual({ name: "orders", field: "source" });
      expect(await current.syncs.get(ENV, "orders")).toBeNull();
   });

   it("answers a push with the syncs it would store, and a read afterwards shows the old state", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const spies = spyOnWrites(current);
      const res = await request(routes(current))
         .patch(`${url}?dryRun=true`)
         .send({
            name: ENV,
            syncs: [
               { name: "twilio", settings: { start_date: "2025-05-05" } },
               {
                  name: "orders",
                  source: "builtin:url",
                  package: "shop",
                  secrets: { token: "orders-token-1" },
               },
            ],
            packages: [{ name: "shop", location: "/nowhere/shop" }],
         });
      expect(res.status).toBe(200);
      expect(res.body.name).toBe(ENV);
      expect(res.body.syncs).toEqual([
         {
            name: "twilio",
            source: "builtin:twilio",
            package: "shop",
            settings: { start_date: "2025-05-05" },
            withheldFields: ["secrets.account_sid"],
         },
         {
            name: "orders",
            source: "builtin:url",
            package: "shop",
            settings: {},
            withheldFields: ["secrets.token"],
         },
      ]);
      expect(wrote(spies)).toEqual([]);
      expect(await syncNames(current)).toEqual(["twilio"]);
      expect((await current.syncs.get(ENV, "twilio"))?.settings).toEqual({
         start_date: "2024-01-01",
      });
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
   });

   it("answers the environment's stored syncs when the body carries none", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const spies = spyOnWrites(current);
      const res = await request(routes(current))
         .patch(`${url}?dryRun=true`)
         .send({ name: ENV, readme: "only a readme" });
      expect(res.status).toBe(200);
      expect(res.body.syncs.map((s: Entry) => s.name)).toEqual(["twilio"]);
      expect(res.body.readme).toBe("only a readme");
      expect(wrote(spies)).toEqual([]);
      expect(
         fs.existsSync(path.join(environmentFolder(ENV), "README.md")),
      ).toBe(false);
   });

   it("refuses what the write refuses, as the write's own 400, and stores nothing", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const app = routes(current);
      const spies = spyOnWrites(current);
      const bodies: Array<[string, string, Entry, number, RegExp?]> = [
         [
            "POST",
            "/api/v0/environments",
            { name: "../escape" },
            400,
            /package name/i,
         ],
         [
            "POST",
            "/api/v0/environments",
            { name: "fresh_env", connections: [{ ...lake(), syncs: [] }] },
            400,
            /environment's own `syncs`/,
         ],
         [
            "POST",
            "/api/v0/environments",
            { name: "fresh_env", packages: [{ name: "p/q" }, { name: "p" }] },
            400,
         ],
         [
            "POST",
            "/api/v0/environments",
            { name: ENV.toUpperCase() },
            400,
            /letter case/,
         ],
         [
            "POST",
            "/api/v0/environments",
            { name: "fresh_env", syncs: [{ ...twilio(), name: "Bad-Name" }] },
            400,
            /sync name/,
         ],
         ["PATCH", url, { name: "another", syncs: [] }, 400, /another|names/i],
         [
            "PATCH",
            url,
            { name: ENV, storageDestinations: [{ name: "d", syncs: [] }] },
            400,
            /environment's own `syncs`/,
         ],
         [
            "PATCH",
            url,
            { name: ENV, syncs: [{ ...twilio(), name: "Bad-Name" }] },
            400,
            /sync name/,
         ],
         [
            "PATCH",
            "/api/v0/environments/absent_env",
            { name: "absent_env" },
            404,
         ],
      ];
      for (const [method, target, body, status, message] of bodies) {
         const res = await request(app)
            [method === "POST" ? "post" : "patch"](`${target}?dryRun=true`)
            .send(body);
         expect(res.status, `${method} ${target} ${JSON.stringify(body)}`).toBe(
            status,
         );
         if (message) expect(res.body.message).toMatch(message);
      }
      expect(wrote(spies)).toEqual([]);
      expect(await syncNames(current)).toEqual(["twilio"]);
      expect(await secretsOf(current)).toEqual({ account_sid: SECRET });
   });

   it("is refused for the built-in environment, as the write is", async () => {
      const current = await openStore({ PUBLISHER_LOGS_ENABLED: "true" });
      const app = routes(current);
      const spies = spyOnWrites(current);
      const sent = [
         ["patch", "/api/v0/environments/logs", { name: "logs" }],
         ["post", "/api/v0/environments", { name: "logs" }],
      ] as const;
      for (const [method, target, body] of sent) {
         const dry = await request(app)
            [method](`${target}?dryRun=true`)
            .send(body);
         expect(wrote(spies), `${method} dry`).toEqual([]);
         const real = await request(app)[method](target).send(body);
         expect(real.status, method).toBe(403);
         expect(dry.status, method).toBe(real.status);
         expect(dry.body.message, method).toBe(real.body.message);
         expect(dry.body.message, method).toMatch(/built into Publisher/);
      }
   });

   it("answers a name that is not a string with a 400 while the built-in environment serves, as the write does", async () => {
      const current = await openStore({ PUBLISHER_LOGS_ENABLED: "true" });
      const app = routes(current);
      for (const target of [
         "/api/v0/environments?dryRun=true",
         "/api/v0/environments",
      ]) {
         const res = await request(app).post(target).send({ name: 5 });
         expect(res.status, target).toBe(400);
         expect(res.body.message, target).toMatch(/Invalid package name/);
      }
   });

   it("is refused when the config is frozen, as the write is", async () => {
      const current = await openStore({ PUBLISHER_FROZEN_CONFIG: "true" });
      const app = routes(current);
      const spies = spyOnWrites(current);
      const sent = [
         ["patch", `/api/v0/environments/${ENV}`, { name: ENV }],
         ["post", "/api/v0/environments", { name: "fresh_env" }],
      ] as const;
      for (const [method, target, body] of sent) {
         const dry = await request(app)
            [method](`${target}?dryRun=true`)
            .send(body);
         expect(wrote(spies), `${method} dry`).toEqual([]);
         const real = await request(app)[method](target).send(body);
         expect(real.status, method).toBe(403);
         expect(dry.status, method).toBe(real.status);
         expect(dry.body.message, method).toBe(real.body.message);
         expect(dry.body.message, method).toMatch(/frozenConfig/);
      }
   });

   it("passes a stored sync whose secrets are withheld, a changed source included, and a new sync that sends none", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const app = routes(current);
      const view = (await request(app).get(url)).body.syncs as Entry[];
      expect(view[0].withheldFields).toEqual(["secrets.account_sid"]);

      // What a host that holds no secret projects: the read, sent back.
      const echoed = await request(app)
         .patch(`${url}?dryRun=true`)
         .send({ name: ENV, syncs: view });
      expect(echoed.status).toBe(200);
      expect(echoed.body.syncs[0].withheldFields).toEqual([
         "secrets.account_sid",
      ]);

      // A source it changes clears the stored secrets, as the write does; it does not refuse.
      const changed = await request(app)
         .patch(`${url}?dryRun=true`)
         .send({
            name: ENV,
            syncs: [{ ...view[0], source: "builtin:url" }],
         });
      expect(changed.status).toBe(200);
      expect(changed.body.syncs[0].source).toBe("builtin:url");
      expect(changed.body.syncs[0].withheldFields).toBeUndefined();
      await push(current, [{ ...view[0], source: "builtin:url" }]);
      expect(await secretsOf(current)).toEqual({});

      // A sync this worker has not stored, with no `secrets`.
      const added = await request(app)
         .patch(`${url}?dryRun=true`)
         .send({
            name: ENV,
            syncs: [{ name: "fresh", source: "builtin:url", package: "shop" }],
         });
      expect(added.status).toBe(200);
      expect(added.body.syncs).toEqual([
         {
            name: "fresh",
            source: "builtin:url",
            package: "shop",
            settings: {},
         },
      ]);
   });

   it("answers 400 to a dryRun that is not true or false, and writes nothing", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const app = routes(current);
      const spies = spyOnWrites(current);
      for (const value of ["1", "yes", "TRUE", "True", ""]) {
         const query = `dryRun=${value}`;
         for (const res of [
            await request(app)
               .post(`/api/v0/environments?${query}`)
               .send({ name: "fresh_env", syncs: [twilio()] }),
            await request(app)
               .patch(`${url}?${query}`)
               .send({ name: ENV, syncs: [] }),
         ]) {
            expect(res.status, query).toBe(400);
            expect(res.body.message, query).toContain("dryRun");
         }
      }
      expect(wrote(spies)).toEqual([]);
      expect(await syncNames(current)).toEqual(["twilio"]);
      expect(fs.existsSync(environmentFolder())).toBe(false);
   });

   it("writes for real with dryRun=false", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const res = await request(routes(current))
         .patch(`${url}?dryRun=false`)
         .send({ name: ENV, syncs: [] });
      expect(res.status).toBe(200);
      expect(await syncNames(current)).toEqual([]);
   });

   it("answers a create of a loaded name as a push, without storing", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const spies = spyOnWrites(current);
      const res = await request(routes(current))
         .post("/api/v0/environments?dryRun=true")
         .send({ name: ENV, syncs: [] });
      expect(res.status).toBe(200);
      expect(res.body.syncs).toEqual([]);
      expect(wrote(spies)).toEqual([]);
      expect(await syncNames(current)).toEqual(["twilio"]);
   });
   describe("answers what the write answers", () => {
      const ducklake = (name: string, extra: object, ducklake: object) => ({
         name,
         type: "ducklake",
         ...extra,
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "catalog.internal",
                  databaseName: "ducklake",
                  userName: "publisher",
                  password: "catalog-secret",
               },
            },
            storage: { bucketUrl: `gs://managed-tier/${name}` },
            ...ducklake,
         },
      });

      // A body the dry run used to pass and the write refuses: each stops inside Environment.create or update.
      const refused: Array<[string, "post" | "patch", Entry]> = [
         [
            "an invalid storage destination on a push",
            "patch",
            {
               name: ENV,
               storageDestinations: [{ name: "d", type: "postgres" }],
            },
         ],
         [
            "a managed connection that is not DuckLake, on a push",
            "patch",
            { name: ENV, connections: [{ ...lake("m"), managed: true }] },
         ],
         [
            "a managed connection that is not DuckLake, on a create",
            "post",
            {
               name: "fresh_env",
               connections: [{ ...lake("m"), managed: true }],
            },
         ],
         [
            "a pooler that is not a mode, on a push",
            "patch",
            { name: ENV, connections: [{ ...lake("m"), pooler: "x" }] },
         ],
         [
            "a pool size of zero, on a create",
            "post",
            {
               name: "fresh_env",
               connections: [{ ...lake("m"), queryPoolSize: 0 }],
            },
         ],
         [
            "a connection that lists the schema a stored destination builds into",
            "patch",
            {
               name: ENV,
               connections: [
                  ducklake(
                     "models",
                     { managed: true },
                     { readableSchemas: ["materialized"] },
                  ),
               ],
            },
         ],
         [
            "a package with no location, on a create",
            "post",
            { name: "fresh_env", packages: [{ name: "shop" }] },
         ],
      ];

      it("answers each body the write refuses with the write's own 400, and stores, installs and registers nothing", async () => {
         const current = await openStore();
         await add(current, [twilio()], [lake()]);
         await current.updateEnvironment(ENV, {
            name: ENV,
            storageDestinations: [
               ducklake("lake_dest", {}, { destinationSchema: "materialized" }),
            ],
         } as never);
         const app = routes(current);
         const rows: Array<[string, "post" | "patch", Entry]> = [
            ...refused,
            ...SYNC_INVALID.flatMap(
               ([label, syncs]): Array<[string, "post" | "patch", Entry]> => [
                  [
                     `${label}, on a create`,
                     "post",
                     { name: "fresh_env", syncs },
                  ],
                  [`${label}, on a push`, "patch", { name: ENV, syncs }],
               ],
            ),
         ];
         const target = (method: "post" | "patch") =>
            method === "post" ? "/api/v0/environments" : url;
         const spies = spyOnWrites(current);
         const stored = JSON.stringify(
            (await request(app).get(url)).body.connections,
         );
         const dry = [];
         for (const [label, method, body] of rows) {
            dry.push(
               await request(app)
                  [method](`${target(method)}?dryRun=true`)
                  .send(body),
            );
            expect(wrote(spies), label).toEqual([]);
         }
         expect(fs.existsSync(environmentFolder())).toBe(false);
         expect(
            JSON.stringify((await request(app).get(url)).body.connections),
         ).toBe(stored);
         for (const [i, [label, method, body]] of rows.entries()) {
            const real = await request(app)[method](target(method)).send(body);
            expect(real.status, label).toBe(400);
            expect(dry[i].status, label).toBe(real.status);
            expect(dry[i].body.reason, label).toBe(real.body.reason);
            expect(dry[i].body.sync, label).toEqual(real.body.sync);
            expect(dry[i].body.message, label).toBe(real.body.message);
         }
      });

      it("answers the environment the write leaves: its connections, destinations, syncs and readme", async () => {
         const current = await openStore();
         await add(current, [twilio()], [lake()]);
         const app = routes(current);
         const spies = spyOnWrites(current);
         const body = {
            name: ENV,
            readme: "would-be readme",
            connections: [
               lake(),
               lake("added"),
               // A second entry under one name: the write keeps the first.
               { ...lake("added"), postgresConnection: { host: "other" } },
            ],
            storageDestinations: [ducklake("dest", {}, {})],
            syncs: [{ name: "orders", source: "builtin:url", package: "shop" }],
         };
         const before = (await request(app).get(url)).body;
         const dry = await request(app).patch(`${url}?dryRun=true`).send(body);
         expect(dry.status).toBe(200);
         expect(dry.body.connections.map((c: Entry) => c.name)).toEqual([
            "lake",
            "added",
         ]);
         expect(dry.body.storageDestinations).toEqual([
            { name: "dest", type: "ducklake" },
         ]);
         // A pushed list replaces the stored syncs.
         expect(dry.body.syncs.map((s: Entry) => s.name)).toEqual(["orders"]);
         expect(wrote(spies)).toEqual([]);
         // Nothing was stored: a read is as it was, and the connection was never added.
         expect((await request(app).get(url)).body).toEqual(before);
         expect(await syncNames(current)).toEqual(["twilio"]);

         const real = await request(app).patch(url).send(body);
         expect(real.status).toBe(200);
         const after = (await request(app).get(url)).body;
         for (const field of [
            "name",
            "resource",
            "readme",
            "connections",
            "storageDestinations",
            "syncs",
         ]) {
            expect(dry.body[field], field).toEqual(after[field]);
         }
      });

      it("answers a create as the write leaves it: connections as the write keeps them, and no package installed", async () => {
         const current = await openStore();
         const app = routes(current);
         const spies = spyOnWrites(current);
         const body = {
            name: "fresh_env",
            connections: [
               lake(),
               { ...lake(), postgresConnection: { host: "other" } },
            ],
            packages: [{ name: "shop", location: "/nowhere/shop" }],
         };
         const dry = await request(app)
            .post("/api/v0/environments?dryRun=true")
            .send(body);
         expect(dry.status).toBe(200);
         expect(wrote(spies)).toEqual([]);
         expect(fs.existsSync(environmentFolder())).toBe(false);
         expect(dry.body.resource).toBeDefined();
         expect(dry.body.connections).toHaveLength(1);
         expect(dry.body.connections[0].attributes).toBeDefined();
         expect(dry.body.connections[0].postgresConnection.host).toBe(
            "127.0.0.1",
         );
      });

      it("answers a create as a real POST of the same body leaves the environment", async () => {
         const current = await openStore();
         const app = routes(current);
         const body = {
            name: "fresh_env",
            readme: "would-be readme",
            connections: [
               lake(),
               { ...lake(), postgresConnection: { host: "other" } },
            ],
            storageDestinations: [ducklake("dest", {}, {})],
            syncs: [{ name: "orders", source: "builtin:url", package: "shop" }],
         };
         const dry = await request(app)
            .post("/api/v0/environments?dryRun=true")
            .send(body);
         expect(dry.status).toBe(200);
         const real = await request(app)
            .post("/api/v0/environments")
            .send(body);
         expect(real.status).toBe(200);
         const after = (
            await request(app).get("/api/v0/environments/fresh_env")
         ).body;
         for (const field of [
            "name",
            "resource",
            "readme",
            "connections",
            "storageDestinations",
            "syncs",
         ]) {
            expect(dry.body[field], field).toEqual(after[field]);
         }
      });
   });
});
