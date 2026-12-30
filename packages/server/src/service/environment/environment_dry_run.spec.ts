// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { logger } from "../../logger";
import { ConnectionController } from "../../controller/connection.controller";
import { installSettings } from "../../test_helpers/settings_env";
import { buildRouteApp } from "../../test_helpers/route_app";
import { startedStore } from "../../test_helpers/started_store";
import * as connectionModule from "../connections/connection";
import { Environment } from "./environment";
import { EnvironmentStore } from "../server_root/environment_store";

/**
 * `?dryRun=true` on an environment write runs the write's checks, stores
 * nothing, and answers the environment the write would leave.
 */

const ENV = "dry_env";
const SECRET = "SEKRET-123";

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "env-dry-run-")),
   );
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

type Entry = Record<string, unknown>;

const twilio = (): Entry => ({
   name: "twilio",
   source: "builtin:twilio",
   package: "shop",
   settings: { start_date: "2024-01-01" },
   secrets: { account_sid: SECRET },
});

const lake = (name = "lake"): Entry => ({
   name,
   type: "postgres",
   postgresConnection: {
      host: "127.0.0.1",
      port: 5432,
      userName: "u",
      databaseName: "d",
      password: SECRET,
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

   /** Every path under the server root, but the store's own files. */
   const serverFiles = () =>
      fs
         .readdirSync(path.join(root, "server"), { recursive: true })
         .map(String)
         .filter((file) => !path.basename(file).startsWith("publisher.db"))
         .sort();

   it("answers a create with the would-be environment in its public view, and stores, installs and lands nothing", async () => {
      const current = await openStore();
      const app = routes(current);
      const spies = spyOnWrites(current);
      const files = serverFiles();
      const res = await request(app)
         .post("/api/v0/environments?dryRun=true")
         .send({
            name: "fresh_env",
            connections: [lake()],
            packages: [{ name: "shop", location: "/nowhere/shop" }],
         });
      expect(res.status).toBe(200);
      expect(res.body.name).toBe("fresh_env");
      expect(res.body.connections[0].withheldFields).toEqual([
         "postgresConnection.password",
      ]);
      expect(res.text).not.toContain(SECRET);
      expect(serverFiles()).toEqual(files);
      expect(res.body.syncs).toEqual([]);
      expect(res.body.connections.map((c: Entry) => c.name)).toEqual(["lake"]);
      expect(wrote(spies)).toEqual([]);
      expect(fs.existsSync(environmentFolder())).toBe(false);
      expect(
         (await request(app).get("/api/v0/environments/fresh_env")).status,
      ).toBe(404);
      expect(await connectionRows(current)).toEqual([]);
   });

   it("refuses a body that carries `syncs`, an empty list too, which it does not check", async () => {
      const current = await openStore();
      await add(current, [twilio()]);
      const app = routes(current);
      const spies = spyOnWrites(current);
      for (const syncs of [[], [twilio()], "x"]) {
         for (const res of [
            await request(app)
               .post("/api/v0/environments?dryRun=true")
               .send({ name: "fresh_env", syncs }),
            await request(app)
               .patch(`${url}?dryRun=true`)
               .send({ name: ENV, syncs }),
         ]) {
            expect(res.status).toBe(400);
            expect(res.body.message).toContain("`syncs`");
            expect(JSON.stringify(res.body)).not.toContain(SECRET);
         }
      }
      expect(wrote(spies)).toEqual([]);
      expect(await syncNames(current)).toEqual(["twilio"]);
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

   it("refuses what the write refuses, with the write's own status, reason and message, and stores nothing", async () => {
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
            409,
            /letter case/,
         ],
         ["PATCH", url, { name: "another" }, 400, /another|names/i],
         [
            "PATCH",
            url,
            { name: ENV, storageDestinations: [{ name: "d", syncs: [] }] },
            400,
            /environment's own `syncs`/,
         ],
         [
            "PATCH",
            "/api/v0/environments/absent_env",
            { name: "absent_env" },
            404,
         ],
      ];
      const send = ([method, target, body]: (typeof bodies)[0], query = "") =>
         request(app)
            [method === "POST" ? "post" : "patch"](`${target}${query}`)
            .send(body);
      const dry = [];
      for (const sent of bodies) dry.push(await send(sent, "?dryRun=true"));
      expect(wrote(spies)).toEqual([]);
      for (const [i, sent] of bodies.entries()) {
         const [method, target, body, status, message] = sent;
         const real = await send(sent);
         const label = `${method} ${target} ${JSON.stringify(body)}`;
         expect(real.status, label).toBe(status);
         expect(dry[i].status, label).toBe(real.status);
         expect(dry[i].body.reason, label).toBe(real.body.reason);
         expect(dry[i].body.message, label).toBe(real.body.message);
         if (message) expect(real.body.message, label).toMatch(message);
      }
      expect(await syncNames(current)).toEqual(["twilio"]);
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
               .send({ name: "fresh_env" }),
            await request(app).patch(`${url}?${query}`).send({ name: ENV }),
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
         .send({ name: ENV, readme: "would-be" });
      expect(res.status).toBe(200);
      expect(res.body.readme).toBe("would-be");
      expect(res.body.connections.map((c: Entry) => c.name)).toEqual(["lake"]);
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

      // Each is refused past the route's own checks, inside the store or the environment.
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
         [
            "a package location that is not text, on a create",
            "post",
            { name: "fresh_env", packages: [{ name: "shop", location: 5 }] },
         ],
         [
            "a readme that is not text, on a create",
            "post",
            { name: "fresh_env", readme: { a: 1 } },
         ],
         ["a null readme, on a push", "patch", { name: ENV, readme: null }],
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
         const target = (method: "post" | "patch") =>
            method === "post" ? "/api/v0/environments" : url;
         const spies = spyOnWrites(current);
         const stored = JSON.stringify(
            (await request(app).get(url)).body.connections,
         );
         const dry = [];
         for (const [label, method, body] of refused) {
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
         for (const [i, [label, method, body]] of refused.entries()) {
            const real = await request(app)[method](target(method)).send(body);
            expect(real.status, label).toBe(400);
            expect(dry[i].status, label).toBe(real.status);
            expect(dry[i].body.reason, label).toBe(real.body.reason);
            expect(dry[i].body.message, label).toBe(real.body.message);
         }
      });

      it("refuses a create whose connection lists the schema a destination of the body builds into, past the route's own check", async () => {
         const current = await openStore();
         const spies = spyOnWrites(current);
         const body = {
            name: "fresh_env",
            connections: [
               ducklake(
                  "models",
                  { managed: true },
                  { readableSchemas: ["materialized"] },
               ),
            ],
            storageDestinations: [
               ducklake("lake_dest", {}, { destinationSchema: "materialized" }),
            ],
         } as never;
         const refusalOf = (sent: Promise<unknown>) =>
            sent.then(
               () => undefined,
               (error: Error) => error,
            );
         // The store's own: the /environments route refuses this body before either, and /projects does not.
         const dry = await refusalOf(current.dryRunAddEnvironment(body));
         expect(wrote(spies)).toEqual([]);
         const real = await refusalOf(current.addEnvironment(body));
         expect(dry?.message).toMatch(/materialized/);
         expect(dry).toEqual(real);
      });

      it("answers the store's own refusal: a stored secret no key opens that the body leaves out, or a sealed value it sends", async () => {
         let current = await openStore();
         await current.addEnvironment({
            name: ENV,
            connections: [lake()],
            storageDestinations: [ducklake("dest", {}, {})],
         } as never);
         await current.storageManager
            .getDuckDbConnection()
            .run("UPDATE secrets SET ciphertext = '$pubsec$damaged'");
         current = await openStore();
         const app = routes(current);
         const spies = spyOnWrites(current);
         const moved = (name: string): Entry => ({
            name,
            type: "postgres",
            postgresConnection: { host: "elsewhere.internal" },
         });
         const sealed: Entry = {
            ...lake("sealed"),
            postgresConnection: {
               ...(lake().postgresConnection as Entry),
               password: "$pubsec$damaged",
            },
         };
         const bodies: Array<[string, "post" | "patch", Entry, number]> = [
            [
               "a changed connection without its secret",
               "patch",
               { name: ENV, connections: [moved("lake")] },
               400,
            ],
            [
               "the same, as a create of the loaded name",
               "post",
               { name: ENV, connections: [moved("lake")] },
               400,
            ],
            [
               "a changed destination without its secret",
               "patch",
               {
                  name: ENV,
                  storageDestinations: [
                     ducklake(
                        "dest",
                        {},
                        {
                           catalog: {
                              postgresConnection: {
                                 host: "elsewhere.internal",
                                 databaseName: "ducklake",
                                 userName: "publisher",
                              },
                           },
                        },
                     ),
                  ],
               },
               400,
            ],
            [
               "a new connection whose secret is a sealed value",
               "patch",
               { name: ENV, connections: [sealed] },
               400,
            ],
            [
               "the same, on a create",
               "post",
               { name: "fresh_env", connections: [sealed] },
               400,
            ],
            [
               "an unchanged connection, sent as a read shows it",
               "patch",
               { name: ENV, connections: [{ name: "lake", type: "postgres" }] },
               200,
            ],
            [
               "a changed connection with its secret",
               "patch",
               { name: ENV, connections: [lake()] },
               200,
            ],
         ];
         const target = (method: "post" | "patch") =>
            method === "post" ? "/api/v0/environments" : url;
         const dry = [];
         for (const [label, method, body] of bodies) {
            dry.push(
               await request(app)
                  [method](`${target(method)}?dryRun=true`)
                  .send(body),
            );
            expect(wrote(spies), label).toEqual([]);
         }
         for (const [i, [label, method, body, status]] of bodies.entries()) {
            const real = await request(app)[method](target(method)).send(body);
            expect(real.status, label).toBe(status);
            expect(dry[i].status, label).toBe(status);
            expect(dry[i].body.message, label).toBe(real.body.message);
            if (status === 400) {
               // The store's words: a validator's 400 would prove nothing here.
               expect(real.body.message, label).toMatch(
                  /decrypt|damaged envelope/,
               );
            }
         }
      });

      it("does not log that an unsettled entry is replaced, which only the write does", async () => {
         const current = await openStore();
         await add(current, [], [lake()]);
         await current.storageManager
            .getDuckDbConnection()
            .run(`UPDATE connections SET config = '{"left":true}'`);
         const app = routes(current);
         const body = {
            name: ENV,
            connections: [
               {
                  ...lake(),
                  postgresConnection: { host: "elsewhere.internal" },
               },
            ],
         };
         const warned = spyOn(logger, "warn");
         const replaced = () =>
            warned.mock.calls.filter(([message]) =>
               String(message).includes("is replaced by an update"),
            ).length;
         try {
            const dry = await request(app)
               .patch(`${url}?dryRun=true`)
               .send(body);
            expect(dry.status).toBe(200);
            expect(replaced()).toBe(0);
            expect((await request(app).patch(url).send(body)).status).toBe(200);
            expect(replaced()).toBe(1);
         } finally {
            warned.mockRestore();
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
         };
         const before = (await request(app).get(url)).body;
         const files = serverFiles();
         const dry = await request(app).patch(`${url}?dryRun=true`).send(body);
         expect(dry.status).toBe(200);
         expect(serverFiles()).toEqual(files);
         expect(dry.text).not.toContain(SECRET);
         expect(dry.text).not.toContain("catalog-secret");
         expect(dry.body.connections.map((c: Entry) => c.name)).toEqual([
            "lake",
            "added",
         ]);
         expect(dry.body.storageDestinations).toEqual([
            { name: "dest", type: "ducklake" },
         ]);
         expect(dry.body.syncs.map((s: Entry) => s.name)).toEqual(["twilio"]);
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
            "location",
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

      it("answers no readme for a create that brings packages, as the write stores none", async () => {
         const current = await openStore();
         const app = routes(current);
         const body = {
            name: "fresh_env",
            readme: "dropped",
            packages: [{ name: "shop", location: "/nowhere/shop" }],
         };
         const dry = await request(app)
            .post("/api/v0/environments?dryRun=true")
            .send(body);
         await request(app).post("/api/v0/environments").send(body);
         const after = await request(app).get("/api/v0/environments/fresh_env");
         expect([dry.status, after.status]).toEqual([200, 200]);
         expect(dry.body.readme).toEqual(after.body.readme);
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
            "location",
            "readme",
            "connections",
            "storageDestinations",
            "syncs",
         ]) {
            expect(dry.body[field], field).toEqual(after[field]);
         }
      });

      it("answers the README and the stored packages a create over an environment that failed to load keeps", async () => {
         const current = await openStore();
         await current.addEnvironment({
            name: ENV,
            readme: "kept readme",
            connections: [lake()],
         } as never);
         const repository = current.storageManager.getRepository();
         const row = await repository.getEnvironmentByName(ENV);
         await repository.ensurePackage(row!.id, "shop");
         const internals = current as unknown as {
            environments: Map<string, Environment>;
            failedEnvironments: Map<string, string>;
         };
         await internals.environments.get(ENV)!.closeAllConnections();
         internals.environments.delete(ENV);
         internals.failedEnvironments.set(ENV, "failed to load");
         const app = routes(current);
         const body = { name: ENV, connections: [lake()] };
         const dry = await request(app)
            .post("/api/v0/environments?dryRun=true")
            .send(body);
         expect(internals.environments.has(ENV)).toBe(false);
         const real = await request(app)
            .post("/api/v0/environments")
            .send(body);
         expect([dry.status, real.status]).toEqual([200, 200]);
         expect(real.body.readme).toBe("kept readme");
         expect(dry.body.readme).toBe(real.body.readme);
         expect(real.body.packages.map((p: Entry) => p.name)).toEqual(["shop"]);
         expect(dry.body.packages).toEqual(real.body.packages);
      });

      it("reads the config's packages for the name, as the write does", async () => {
         fs.writeFileSync(
            path.join(root, "server", "publisher.config.json"),
            JSON.stringify({
               environments: [
                  {
                     name: "conf_env",
                     packages: [{ name: "shop", location: "/nowhere/shop" }],
                  },
               ],
            }),
         );
         const current = await openStore();
         const app = routes(current);
         await request(app).delete("/api/v0/environments/conf_env");
         const send = (query: string, body: Entry) =>
            request(app)
               .post(`/api/v0/environments${query}`)
               .send({ name: "conf_env", ...body });
         const dry = await send("?dryRun=true", { packages: [] });
         const real = await send("", { packages: [] });
         expect([dry.status, real.status]).toEqual([400, 400]);
         expect(dry.body.message).toBe(real.body.message);
         const preview = await send("?dryRun=true", { readme: "dropped" });
         await send("", { readme: "dropped" });
         const after = await request(app).get("/api/v0/environments/conf_env");
         expect([preview.status, after.status]).toEqual([200, 200]);
         expect(preview.body.readme).toEqual(after.body.readme);
      });
   });
});
