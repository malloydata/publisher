// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Environment } from "../service/environment/environment";

/** Takes a version's copy out of memory, so that the next request for it makes one again. */
export function unloadVersion(
   environment: Environment,
   packageName: string,
   versionId: string,
): void {
   environment.getVersionService()!.cache.evict(packageName, versionId);
}
