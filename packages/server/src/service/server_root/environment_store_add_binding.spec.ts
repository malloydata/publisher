// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Environment } from "../environment/environment";
import { EnvironmentStore } from "./environment_store";
import { environmentKeyOf, type EnvironmentKey } from "../core/registry_keys";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";

/**
 * A new environment is served only once its version rules are bound. A
 * publish from a location is always a version, so an environment in the map
 * with no version rules could only refuse one; and an add whose database
 * write fails must not leave the environment mapped and unbound until a
 * restart.
 */

let restoreSettings: (() => void) | undefined;
let root: string;
let store: EnvironmentStore | undefined;

type StoreInternals = {
   environments: Map<EnvironmentKey, Environment>;
   storageManager: {
      getRepository(): { getEnvironmentByName(name: string): Promise<unknown> };
      close(): Promise<void>;
   };
};

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "environment-add-binding-")),
   );
   const server = path.join(root, "server");
   fs.mkdirSync(server);
   restoreSettings = installSettings({ env: {}, cwd: server }).restore;
   store = startedStore(new EnvironmentStore(server));
   await store.finishedInitialization;
});

afterEach(async () => {
   if (store) {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      await (store as unknown as StoreInternals).storageManager.close();
      store = undefined;
   }
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

describe("adding an environment", () => {
   it("binds its version rules before it is in the map", async () => {
      const internals = store as unknown as StoreInternals;
      const set = internals.environments.set.bind(internals.environments);
      const boundAtSet: boolean[] = [];
      internals.environments.set = (name, environment) => {
         boundAtSet.push(environment.getVersionService() !== null);
         return set(name, environment);
      };
      const added = await store!.addEnvironment({
         name: "fresh",
         packages: [],
         connections: [],
      });
      expect(boundAtSet).toEqual([true]);
      expect(added.getVersionService()).not.toBeNull();
   });

   it("leaves nothing mapped, and closes what it built, when its database row cannot be written", async () => {
      const internals = store as unknown as StoreInternals;
      const repository = internals.storageManager.getRepository();
      const original = repository.getEnvironmentByName.bind(repository);
      repository.getEnvironmentByName = async () => {
         throw new Error("catalog database unreachable");
      };
      // The environment the add built, closed before the error is rethrown.
      const closed: string[] = [];
      const close = spyOn(
         Environment.prototype,
         "closeAllConnections",
      ).mockImplementation(async function (this: Environment) {
         closed.push(this.getEnvironmentName());
      });
      try {
         await expect(
            store!.addEnvironment({
               name: "unwritten",
               packages: [],
               connections: [],
            }),
         ).rejects.toThrow("catalog database unreachable");
      } finally {
         repository.getEnvironmentByName = original;
         close.mockRestore();
      }
      expect(closed).toEqual(["unwritten"]);
      expect(internals.environments.has(environmentKeyOf("unwritten"))).toBe(
         false,
      );
      expect(
         store!
            .getLoadedEnvironments()
            .map((environment) => environment.getEnvironmentName()),
      ).not.toContain("unwritten");
   });
});
