// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { EnvironmentStore } from "./environment_store";
import { parseEnvironmentName } from "../core/identity";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";

/**
 * Concurrent loads and reloads of one environment build it once: every
 * caller queues on one mutex for the name, and a reload shares the reload
 * already in flight, so the config is read, the connections synced and the
 * environment built once, not once per request.
 */

const ENV = "lock_env";

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "env-reload-lock-")),
   );
   fs.mkdirSync(path.join(root, "server"));
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
   }).restore;
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
   await store.addEnvironment({ name: ENV, connections: [] } as never);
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

describe("concurrent reloads of one environment", () => {
   it("six concurrent reload=true requests build it once, and all get that build", async () => {
      const builds = spyOn(store!, "addEnvironment");
      const name = parseEnvironmentName(ENV);
      const answers = await Promise.all(
         Array.from({ length: 6 }, () => store!.getEnvironment(name, true)),
      );
      expect(builds).toHaveBeenCalledTimes(1);
      expect(new Set(answers).size).toBe(1);
      // And the next reload, after that one settled, builds again.
      await store!.getEnvironment(name, true);
      expect(builds).toHaveBeenCalledTimes(2);
   });

   // SD-P2a (SD-Q14): the lock is a field of the environment's node, which
   // lives as long as the environment: nothing is left held once every caller
   // has finished, and the next reload takes the same lock.
   it("leaves the environment's lock free once every caller has finished", async () => {
      const name = parseEnvironmentName(ENV);
      const nodes = (
         store as unknown as {
            environmentNodes: {
               nodes: Map<string, { lock: { isLocked(): boolean } }>;
            };
         }
      ).environmentNodes.nodes;
      await Promise.all([
         store!.getEnvironment(name, true),
         store!.getEnvironment(name, true),
      ]);
      const node = nodes.get(ENV)!;
      expect(node.lock.isLocked()).toBe(false);
      await store!.getEnvironment(name, true);
      expect(nodes.get(ENV)).toBe(node);
      expect(node.lock.isLocked()).toBe(false);
   });
});
