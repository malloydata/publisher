// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored row's shape: what the store reads and writes, never the API's.

export interface PackageRecord {
   id: string;
   environmentId: string;
   name: string;
   /** Null when cleared; absent when never set. */
   description?: string | null;
   manifestPath: string;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
   /**
    * The package's `latest` version, or null when it has none. Moved only by
    * the version calls (`commitPublish`, `setLatestVersion`); `createPackage`
    * and `updatePackage` never write it.
    */
   latestVersion?: string | null;
}
