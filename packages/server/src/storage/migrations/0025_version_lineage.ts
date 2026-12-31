// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, step 3: the version columns v1 needs. `seq` is the
// server's order of a package's versions (a publish takes the package's
// highest plus one), `origin` what made the version ('publish', 'republish',
// 'edit', 'migration'), `parent_version` the version it was made from (NULL
// for a publish), `pinned` whether retention keeps it. Existing versions are
// numbered in the order they were made, after any number a package already
// has, and are publishes. Nullable, so the release before still inserts a
// version (its row reads as an unnumbered, unpinned publish; the next publish
// takes the highest number the package has). The unique key on seq is migration 0026: DuckDB
// cannot create an index in the transaction that backfilled the column.
//
// Rewritten on purpose for DuckDB 2.0 (0.30.0): the default was spelled
// `false`, which DuckDB 1.5 stores as CAST('f' AS BOOLEAN) and 2.0 as `false`.
// The shape check compares that text, so a store made on one engine was
// refused on the other. Both engines store this spelling as it is written.

import type { Migration } from "./migration";

export const versionLineage: Migration = {
   id: 25,
   name: "version_lineage",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS seq BIGINT",
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS origin VARCHAR",
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS parent_version VARCHAR",
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS pinned BOOLEAN DEFAULT CAST('f' AS BOOLEAN)",
      `UPDATE versions SET seq = numbered.n
       FROM (
          SELECT v.environment_id, v.package_name, v.version_id,
                 coalesce(top.seq, 0) + row_number() OVER (
                    PARTITION BY v.environment_id, v.package_name
                    ORDER BY v.created_at, v.version_id
                 ) AS n
          FROM versions v
          LEFT JOIN (
             SELECT environment_id, package_name, max(seq) AS seq
             FROM versions GROUP BY environment_id, package_name
          ) top
            ON top.environment_id = v.environment_id
           AND top.package_name = v.package_name
          WHERE v.seq IS NULL
       ) numbered
       WHERE versions.environment_id = numbered.environment_id
         AND versions.package_name = numbered.package_name
         AND versions.version_id = numbered.version_id`,
      "UPDATE versions SET origin = 'publish' WHERE origin IS NULL",
      "UPDATE versions SET pinned = false WHERE pinned IS NULL",
   ],
};
