// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * For the preloads here (`bun --preload`), which patch a server started from source:
 * a load worker does not get the server's preload, so it starts from `script` instead,
 * which patches it and then loads the real worker.
 */

import { PackageLoadPool } from "../../../../src/service/package/load/package_load_pool";

export function startWorkersFrom(script: URL): void {
   const pool = PackageLoadPool.prototype as unknown as {
      workerScript: URL;
      spawnWorker(): unknown;
   };
   const spawnWorker = pool.spawnWorker;
   pool.spawnWorker = function () {
      this.workerScript = script;
      return spawnWorker.call(this);
   };
}
