// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A connection PATCH that leaves out `type` merges over the stored entry,
// which is read from its settings and secret (#2842, step 2) with the row's
// name and type, so the type is kept and the password with it.
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { ConnectionController } from "../../controller/connection.controller";
import { API_PREFIX, buildRouteApp } from "../../test_helpers/route_app";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { EnvironmentStore } from "./environment_store";

describe("PATCH a connection without its type, over the real store", () => {
   let root: string;
   let store: EnvironmentStore;
   let restoreSettings: () => void;

   beforeEach(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "connection-partial-patch-")),
      );
      restoreSettings = installSettings({ env: {}, cwd: root }).restore;
      store = startedStore(new EnvironmentStore(root));
      await store.finishedInitialization;
      await store.addEnvironment({
         name: "e1",
         packages: [],
         connections: [
            {
               name: "lake",
               type: "postgres",
               postgresConnection: {
                  host: "127.0.0.1",
                  port: 5432,
                  userName: "u",
                  databaseName: "d",
                  password: "pw-secret",
               },
            },
         ],
      } as never);
   });

   afterEach(async () => {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
      restoreSettings();
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("keeps the stored type", async () => {
      const app = buildRouteApp({
         environmentStore: store,
         connectionController: new ConnectionController(store),
      } as never);
      const url = `${API_PREFIX}/environments/e1/connections/lake`;
      const patched = await request(app)
         .patch(url)
         .send({ postgresConnection: { host: "127.0.0.9" } });
      expect(patched.status).toBe(200);
      const read = await request(app).get(url);
      expect(read.status).toBe(200);
      expect(read.body.type).toBe("postgres");
      expect(read.body.postgresConnection.host).toBe("127.0.0.9");
      expect(JSON.stringify(read.body)).not.toContain("pw-secret");
   });
});
