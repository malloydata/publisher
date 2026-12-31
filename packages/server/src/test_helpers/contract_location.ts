// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver } from "../storage/catalog_driver";
import { putLocation } from "../storage/duckdb/VersionContractRepository";

/** Record where a version's host keeps its contract, as a publish does. */
export function putContractLocation(
   db: CatalogDriver,
   key: readonly [
      environmentId: string,
      packageName: string,
      versionId: string,
   ],
   location: string | null,
   contentHash: string | null,
): Promise<void> {
   return db.transaction((tx) => putLocation(tx, key, contentHash, location));
}
