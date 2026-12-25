// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored connection whose config is not an object (#2842, step 2) fails
// only its own environment's load, with a loadErrors entry naming the row
// and no value; the server and every other environment load.
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { EnvironmentStore } from "./environment_store";

type WithStorage = {
   storageManager: {
      close(): Promise<void>;
      getDuckDbConnection(): {
         run(sql: string, params?: unknown[]): Promise<void>;
         get<T>(sql: string, params?: unknown[]): Promise<T | null>;
      };
   };
};

const connection = (name: string, password: string) => ({
   name,
   type: "postgres",
   postgresConnection: {
      host: "127.0.0.1",
      port: 5432,
      userName: "u",
      databaseName: "d",
      password,
   },
});

describe("a stored connection whose config is not an object", () => {
   let root: string;
   let restoreSettings: () => void;
   const opened: EnvironmentStore[] = [];

   const open = async () => {
      const store = startedStore(new EnvironmentStore(root));
      opened.push(store);
      await store.finishedInitialization;
      return store;
   };
   const close = async (store: EnvironmentStore) => {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      await (store as unknown as WithStorage).storageManager.close();
   };

   beforeEach(() => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "malformed-connection-row-")),
      );
      restoreSettings = installSettings({ env: {}, cwd: root }).restore;
   });

   afterEach(async () => {
      for (const store of opened.splice(0)) {
         await close(store).catch(() => undefined);
      }
      restoreSettings();
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("fails only its environment's load, naming the row and no value", async () => {
      const first = await open();
      for (const [env, password] of [
         ["broken", "pw-broken"],
         ["healthy", "pw-healthy"],
      ]) {
         await first.addEnvironment({
            name: env,
            packages: [],
            connections: [connection("w", password)],
         } as never);
      }
      // As a store from before the split holds a damaged row: config alone.
      const db = (
         first as unknown as WithStorage
      ).storageManager.getDuckDbConnection();
      const row = await db.get<{ id: string }>(
         "SELECT c.id FROM connections c JOIN environments e ON e.id = c.environment_id WHERE e.name = 'broken'",
      );
      await db.run(
         // Valid JSON that is a string, not an object, and still holds a
         // password: it must never reach a log or a loadErrors entry.
         "UPDATE connections SET config = ?, settings = NULL, secret_ref = NULL WHERE id = ?",
         [JSON.stringify(JSON.stringify({ password: "pw-broken" })), row!.id],
      );
      await db.run("DELETE FROM secrets WHERE ref = ?", [
         `connections/${row!.id}`,
      ]);
      await close(first);
      opened.splice(0);

      const second = await open();
      const loaded = second
         .getLoadedEnvironments()
         .map((e) => e.metadata?.name);
      expect(loaded).toContain("healthy");
      expect(loaded).not.toContain("broken");
      const problems = second.getLoadProblems();
      const entry = problems.find((p) => p.environment === "broken");
      expect(entry?.message).toContain(`connections row ${row!.id}`);
      expect(JSON.stringify(problems)).not.toContain("pw-");
   });
});
