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

/**
 * A compile that gave no result of the package. `unread`: it could not read
 * something from the database, which is kept beside the last result. `read`:
 * it read everything, though not from the version's contract, so it only
 * clears an earlier `unread`, and, when `compiled` (every file did), an
 * earlier `failed`, which is no longer so. It never becomes the result.
 */
export type ReadOutcome =
   | { result: "unread"; finishedAt: Date }
   | { result: "read"; finishedAt: Date; compiled: boolean };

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
   /** No publish of it succeeded: it has no `packages` row and never served. */
   neverPublished: boolean;
}

interface ListedFacts {
   description: string | null;
   location: string | null;
   lastCompile: LastCompile | null;
   /** When the last compile failed to read the database; null when it did not. */
   lastReadFailureAt: Date | null;
}
