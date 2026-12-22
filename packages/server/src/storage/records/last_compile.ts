// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored row's shape: what the store reads and writes, never the API's.

/** How a compile of a version, or of a package with no version, ended. */
export type LastCompile =
   | { result: "succeeded"; finishedAt: Date }
   | {
        result: "failed";
        finishedAt: Date;
        /** Why, as callers may read it: redacted before it is stored. */
        error: string;
     };

/** What a package list reads of one package, in one statement. */
export interface PackageListRecord {
   name: string;
   /** Whether the package has published versions. */
   versioned: boolean;
   /** Its `latest` version; null while none is, or it has no versions. */
   latestVersion: string | null;
   /** The package's own row: what a package with no version is listed from. */
   package: ListedFacts;
   /** Its `latest` version's row. */
   latest: ListedFacts;
   /** Its first publish failed: it has no `packages` row and never served. */
   neverPublished: boolean;
}

export interface ListedFacts {
   description: string | null;
   location: string | null;
   lastCompile: LastCompile | null;
}
