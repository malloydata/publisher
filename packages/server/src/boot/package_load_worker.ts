// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a package-load worker thread runs: the worker, the job that makes saved
 * models, and the one that lists a version from them. They meet here because the maker reads the parts of the
 * server that a load is made of, and so cannot be one of them. No logic here.
 *
 * `build.ts` bundles it as `dist/package_load_worker.mjs`. The listing reads
 * `Package`, and with it most of the server's modules: a worker runs none of the
 * server, but it loads them when it starts.
 */

import { toList } from "../service/compile/saves/version_to_list";
import { runSavesJob } from "../service/compile/saves/whole_saves";
import { Package } from "../service/package/package";
import type { ListingJob } from "../service/package/version_listing";
import { startPackageLoadWorker } from "../service/package/load/package_load_worker";

startPackageLoadWorker(runSavesJob, (job) =>
   Package.listVersion(toList(job as ListingJob)),
);
