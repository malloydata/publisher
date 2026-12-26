// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a package-load worker thread runs: the worker, and the job that makes
 * saved models. The two meet here because the maker reads the parts of the
 * server that a load is made of, and so cannot be one of them. No logic here.
 *
 * `build.ts` bundles it as `dist/package_load_worker.mjs`, so a worker does not
 * load the whole server.
 */

import { runSavesJob } from "../service/compile/saves/whole_saves";
import { startPackageLoadWorker } from "../service/package/load/package_load_worker";

startPackageLoadWorker(runSavesJob);
