// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `store` with `start()` called, as the composition root leaves it: it holds its
 * versions, its initialization runs in the background, and `finishedInitialization`
 * settles when that is done. The constructor alone does no I/O.
 */

import {
   getPackageLoadPool,
   getPackageLoadWorkerCount,
} from "../service/package/load/package_load_pool";
import { EnvironmentStore } from "../service/server_root/environment_store";
import { holdVersions } from "../service/start/server_versions";
import { settings } from "../settings";

export function startedStore<T extends { start(): Promise<void> }>(
   store: T,
): T {
   if (store instanceof EnvironmentStore) {
      holdVersions(store, {
         // The specs of a process share the one pool, so no server's start may limit it.
         pool: {
            makeSaves: (request) => getPackageLoadPool().makeSaves(request),
            jobsAfterReady: () => {},
         },
         workers: getPackageLoadWorkerCount(),
         timeoutMs: settings.get("packageLoad.timeoutMs"),
      });
   }
   void store.start();
   return store;
}
