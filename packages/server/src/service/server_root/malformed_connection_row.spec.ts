// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored connection with no settings, whose config is not an object, fails
// alone: the start names it and no value, what uses it is refused, and its
// environment loads and serves its other connections.
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ConnectionSecretUnreadableError } from "../../errors";
import { logger } from "../../logger";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { parseEnvironmentName } from "../core/identity";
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

   it("fails alone, named by the start with no value", async () => {
      const first = await open();
      for (const [env, password] of [
         ["broken", "pw-broken"],
         ["healthy", "pw-healthy"],
      ]) {
         await first.addEnvironment({
            name: env,
            packages: [],
            connections: [connection("w", password), connection("x", password)],
         } as never);
      }
      // As a store from before the split holds a damaged row: config alone.
      const db = (
         first as unknown as WithStorage
      ).storageManager.getDuckDbConnection();
      const row = await db.get<{ id: string }>(
         "SELECT c.id FROM connections c JOIN environments e ON e.id = c.environment_id WHERE e.name = 'broken' AND c.name = 'w'",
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

      const warn = spyOn(logger, "warn");
      let warned: unknown[][];
      let second: EnvironmentStore;
      try {
         second = await open();
         warned = [...warn.mock.calls] as unknown[][];
      } finally {
         warn.mockRestore();
      }
      const named = warned.filter(
         ([, meta]) =>
            (meta as { code?: string } | undefined)?.code ===
            "store_entry_not_settled",
      );
      expect(named).toHaveLength(1);
      expect(named[0][0]).toContain('Connection "w" in environment "broken"');
      expect(JSON.stringify(warned)).not.toContain("pw-");
      expect(JSON.stringify(second.getLoadProblems())).not.toContain("pw-");

      expect(
         second
            .getLoadedEnvironments()
            .map((e) => e.metadata?.name)
            .sort(),
      ).toEqual(["broken", "healthy"]);
      const broken = await second.getEnvironment(
         parseEnvironmentName("broken"),
      );
      const refused = await broken.getMalloyConnection("w").catch((e) => e);
      expect(refused).toBeInstanceOf(ConnectionSecretUnreadableError);
      expect(String(refused)).not.toContain("pw-");
      expect(broken.getApiConnection("x").postgresConnection?.host).toBe(
         "127.0.0.1",
      );
   });
});
