// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Preloaded into a server: each job that a load worker takes adds a line to
 * `JOBS_FILE`, with how many jobs run then, this one included.
 */

import * as fs from "fs";
import { PackageLoadPool } from "../../../../src/service/package/load/package_load_pool";

const pool = PackageLoadPool.prototype as unknown as {
   workers: { exited: boolean; inFlight: Set<string> }[];
   dispatchToWorker(...of: unknown[]): Promise<void>;
};
const { dispatchToWorker } = pool;
pool.dispatchToWorker = function (...of) {
   const done = dispatchToWorker.apply(this, of);
   const running = this.workers
      .filter(({ exited }) => !exited)
      .reduce((sum, { inFlight }) => sum + inFlight.size, 0);
   fs.appendFileSync(process.env.JOBS_FILE!, `${running}\n`);
   return done;
};
