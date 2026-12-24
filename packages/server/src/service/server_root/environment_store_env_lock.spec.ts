// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   BadRequestError,
   EnvironmentNotFoundError,
   PackageVersionError,
} from "../../errors";
import { EnvironmentStore } from "./environment_store";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";

/**
 * Every write of an environment (create, update, delete, and the load or
 * reload of it) holds one mutex for the environment, keyed by its folded
 * name. An update paused mid-way used to finish after a delete that ran
 * meanwhile and put the environment, and its row, back; two creates of
 * `Sales` and `sales` both passed the case-variant check.
 */

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "env-write-lock-")),
   );
   fs.mkdirSync(path.join(root, "server"));
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
   }).restore;
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
});

afterEach(async () => {
   if (store) {
      for (const env of store.getLoadedEnvironments()) {
         await env.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
   }
   store = undefined;
   restoreSettings?.();
   fs.rmSync(root, { recursive: true, force: true });
});

const tick = () => new Promise((resolve) => setTimeout(resolve, 30));

async function storedRow(name: string): Promise<unknown> {
   return store!.storageManager.getRepository().getEnvironmentByName(name);
}

describe("an environment's writes are serialized", () => {
   it("a delete during an update waits for it, and the environment stays deleted", async () => {
      const env = await store!.addEnvironment({
         name: "sales",
         connections: [],
      } as never);
      let resume!: () => void;
      const paused = new Promise<void>((r) => (resume = r));
      const realUpdate = env.update.bind(env);
      let persisted = false;
      spyOn(env, "update").mockImplementation(async (payload, options) => {
         await paused;
         return realUpdate(payload, {
            persist: async (change) => {
               await options?.persist?.(change);
               persisted = true;
            },
         });
      });

      // A readme change, which the update writes to the catalog.
      const update = store!.updateEnvironment("sales", {
         name: "sales",
         readme: "updated",
      } as never);
      await tick(); // the update is inside Environment.update
      const deleted = store!.deleteEnvironment("sales");
      await tick();
      resume();
      await update;
      await deleted;

      expect(persisted).toBe(true);
      expect(store!.peekEnvironment("sales")).toBeUndefined();
      expect(await storedRow("sales")).toBeFalsy();
   });

   it("an update that waited behind a delete answers 404", async () => {
      const env = await store!.addEnvironment({
         name: "sales",
         connections: [],
      } as never);
      let resume!: () => void;
      const paused = new Promise<void>((r) => (resume = r));
      const realClose = env.closeAllConnections.bind(env);
      spyOn(env, "closeAllConnections").mockImplementation(async () => {
         await paused;
         return realClose();
      });

      const deleted = store!.deleteEnvironment("sales");
      await tick(); // the delete is closing the environment's connections
      const update = store!
         .updateEnvironment("sales", {
            name: "sales",
            connections: [],
         } as never)
         .catch((error: unknown) => error);
      await tick();
      resume();
      await deleted;

      expect(await update).toBeInstanceOf(EnvironmentNotFoundError);
      expect(store!.peekEnvironment("sales")).toBeUndefined();
      expect(await storedRow("sales")).toBeFalsy();
   });

   it("refuses a create of `sales` after `Sales`, as it always has", async () => {
      await store!.addEnvironment({ name: "Sales", connections: [] } as never);
      await expect(
         store!.addEnvironment({ name: "sales", connections: [] } as never),
      ).rejects.toMatchObject({ reason: "ENVIRONMENT_NAME_CASE_CONFLICT" });
   });

   it("refuses a create whose name is not a string with a 400, not a coercion error", async () => {
      await expect(
         store!.addEnvironment({
            name: { toString: null },
            connections: [],
         } as never),
      ).rejects.toBeInstanceOf(BadRequestError);
   });

   it("refuses one of two concurrent creates of `Sales` and `sales`, as it does them in turn", async () => {
      const outcomes = await Promise.allSettled([
         store!.addEnvironment({ name: "Sales", connections: [] } as never),
         store!.addEnvironment({ name: "sales", connections: [] } as never),
      ]);
      const refused = outcomes.filter((o) => o.status === "rejected");
      expect(refused).toHaveLength(1);
      expect((refused[0] as PromiseRejectedResult).reason).toBeInstanceOf(
         PackageVersionError,
      );
      expect(
         store!
            .getLoadedEnvironments()
            .map((e) => e.metadata.name)
            .filter((n) => n?.toLowerCase() === "sales"),
      ).toHaveLength(1);
   });
});
