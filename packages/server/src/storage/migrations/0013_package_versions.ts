// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.11.0 (#1354): native, immutable package versions.
//
// One `versions` row per published version, keyed by the version string. The
// row is the authority on which versions exist and where each lives:
// `dir_name` is its folder under the package (the version with `+` written as
// `_`), a folder with no row is an orphan removed at startup, and a row whose
// folder is missing is fetched again from `source_location` and kept only if it
// hashes to `content_hash`. No foreign key to `environments`: a release that
// predates versions never drops this table on `--init`, and DuckDB refuses to
// drop a table another table references, even an empty one.
//
// `packages.latest_version` is the package's one `latest` pointer, NULL for a
// package with no versions; `materializations.version` is the version a run
// built.

import type { Migration } from "./migration";

export const packageVersions: Migration = {
   id: 13,
   name: "package_versions",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS versions (
         version_id VARCHAR NOT NULL,
         environment_id VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         dir_name VARCHAR NOT NULL,
         content_hash VARCHAR NOT NULL,
         source_location VARCHAR,
         manifest_path VARCHAR,
         archive_status VARCHAR NOT NULL,
         archived_at TIMESTAMP,
         promoted_at TIMESTAMP,
         demoted_at TIMESTAMP,
         description VARCHAR,
         git_commit_sha VARCHAR,
         git_ref VARCHAR,
         created_at TIMESTAMP NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_id, package_name, version_id)
      )
      `,
      "CREATE INDEX IF NOT EXISTS idx_versions_environment_package ON versions(environment_id, package_name)",
      "ALTER TABLE packages ADD COLUMN IF NOT EXISTS latest_version VARCHAR",
      "ALTER TABLE materializations ADD COLUMN IF NOT EXISTS version VARCHAR",
   ],
};
