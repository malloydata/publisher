// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `versions.files`: a published version's file manifest, each file's
// package-relative path, size and sha256 (and each file that could not be
// named by its content, by path), as JSON. Written at publish, from the same
// read as `content_hash`; the version's files are verified against it each
// time they are written to disk again (a placement of the same content, a
// restore). A stored source that reads a package file folds it into its
// address (docs/addressing-design.md §1.1).
//
// Nullable: a version published before this migration has none until its
// files are next written to disk, which fills it once; until then its
// sources fold the version id. The release before neither reads nor writes
// it.

import type { Migration } from "./migration";

export const versionFiles: Migration = {
   id: 30,
   name: "version_files",
   compatibleWithPrior: true,
   statements: ["ALTER TABLE versions ADD COLUMN IF NOT EXISTS files VARCHAR"],
};
