// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { ConnectionController } from "../../controller/connection.controller";
import { buildRouteApp } from "../../test_helpers/route_app";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { EnvironmentStore } from "../server_root/environment_store";

const ENV = "syncs_env";

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(() => {
   root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "no-syncs-")));
   fs.mkdirSync(path.join(root, "server"));
});

afterEach(async () => {
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

async function openStore(): Promise<EnvironmentStore> {
   // One store at a time on the root: a second one opened over a store
   // still holding publisher.db cannot open it on Windows.
   await closeStore();
   restoreSettings?.();
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
      env: {},
   }).restore;
   const opened = startedStore(new EnvironmentStore(path.join(root, "server")));
   store = opened;
   await opened.finishedInitialization;
   return opened;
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

const add = (current: EnvironmentStore) =>
   current.addEnvironment({ name: ENV, connections: [lake()] } as never);

/** Each stored connection, with what its row and its secret hold, as text. */
const connectionRows = async (current: EnvironmentStore) =>
   (
      await current.storageManager.getDuckDbConnection().all<{ name: string }>(
         `SELECT c.name, c.type, c.config, c.settings, s.ciphertext
          FROM connections c LEFT JOIN secrets s ON s.ref = c.secret_ref
          ORDER BY c.name`,
      )
   ).map((row) => ({ name: row.name, stored: JSON.stringify(row) }));

function routes(current: EnvironmentStore) {
   return buildRouteApp({
      environmentStore: current,
      connectionController: new ConnectionController(current),
   } as never);
}

function writeConfig(environment: Entry) {
   fs.writeFileSync(
      path.join(root, "server", "publisher.config.json"),
      JSON.stringify({ environments: [environment] }),
   );
}

describe("`syncs` is refused", () => {
   const sync = { name: "tracker", secrets: { token: "SEKRET-OLD" } };
   const destination = (extra: Entry) => ({
      name: "dest",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: { host: "catalog.internal", databaseName: "d" },
         },
         storage: { bucketUrl: "gs://bucket/dest" },
         destinationSchema: "extracts",
      },
      ...extra,
   });

   const bodies: [string, Entry, string][] = [
      ["at the environment", { syncs: [sync] }, `environment "${ENV}"`],
      ["as an empty list", { syncs: [] }, `environment "${ENV}"`],
      ["as null", { syncs: null }, `environment "${ENV}"`],
      [
         "inside a connection",
         { connections: [{ ...lake(), syncs: [sync] }] },
         `connection "lake" of environment "${ENV}"`,
      ],
      [
         "inside a storage destination",
         { storageDestinations: [destination({ syncs: [] })] },
         `storage destination "dest" of environment "${ENV}"`,
      ],
   ];

   it.each(bodies)(
      "on a create and a push %s, naming what to remove and never a secret",
      async (_where, body, named) => {
         const current = await openStore();
         const app = routes(current);
         const created = await request(app)
            .post("/api/v0/environments")
            .send({ name: ENV, ...body });
         await add(current);
         const rowsBefore = await connectionRows(current);
         const patched = await request(app)
            .patch(`/api/v0/environments/${ENV}`)
            .send({ name: ENV, ...body });
         for (const answered of [created, patched]) {
            expect(answered.status).toBe(400);
            expect(answered.body.message).toContain(
               `\`syncs\` is no longer supported: remove it from ${named}.`,
            );
            expect(JSON.stringify(answered.body)).not.toContain("SEKRET-OLD");
         }
         expect(await connectionRows(current)).toEqual(rowsBefore);
      },
   );

   it("on the connection routes", async () => {
      const current = await openStore();
      await add(current);
      const app = routes(current);
      const patched = await request(app)
         .patch(`/api/v0/environments/${ENV}/connections/lake`)
         .send({ syncs: [sync] });
      const created = await request(app)
         .post(`/api/v0/environments/${ENV}/connections/second`)
         .send({ ...lake("second"), syncs: [] });
      for (const answered of [patched, created]) {
         expect(answered.status).toBe(400);
         expect(answered.body.message).toContain(
            "`syncs` is no longer supported: remove it",
         );
      }
      expect((await connectionRows(current)).map((r) => r.name)).toEqual([
         "lake",
      ]);
   });

   it.each(bodies)(
      "in publisher.config.json %s, stopping the boot before the store is touched",
      async (_where, body, named) => {
         await add(await openStore());
         await closeStore();
         const file = path.join(root, "server", "publisher.db");
         const before = fs.readFileSync(file);
         writeConfig({
            name: ENV,
            packages: [{ name: "p", location: "./p" }],
            connections: [lake()],
            ...body,
         });
         const current = await openStore();
         expect(current.getInitError()).toContain(`remove it from ${named}.`);
         expect(current.getInitError()).not.toContain("SEKRET-OLD");
         await closeStore();
         expect(fs.readFileSync(file).equals(before)).toBe(true);
      },
   );

   it("in an entry the config would skip as invalid", async () => {
      writeConfig({ name: ENV, syncs: [sync] });
      const current = await openStore();
      expect(current.getInitError()).toContain("`syncs`");
      expect(fs.existsSync(path.join(root, "server", "publisher.db"))).toBe(
         false,
      );
   });
});
