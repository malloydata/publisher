// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/design/server-domain.md §1.4 (SD-H2): `versions.owner`, who controls
// the version, as `standalone` or `host:<id>`. A version a host bound or built
// on /api/v0 (`host_owned`, migration 0016) is `host:legacy`; every other is
// `standalone`. `host_owned` is still written beside it (SD-HO-K9 says until
// when), so the release before reads what this one writes.
//
// Nullable, so the release before still inserts a version after a rollback:
// its row has no owner, and this release reads it from `host_owned` (a NULL
// `host_owned` with a manifest is a host's, as 0016's reading says). Rows the
// release before writes are not backfilled when this release rolls forward
// again; the read covers them.

import type { Migration } from "./migration";

export const versionsOwner: Migration = {
   id: 29,
   name: "versions_owner",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS owner VARCHAR",
      `UPDATE versions SET owner = CASE
          WHEN host_owned IS TRUE
            OR (host_owned IS NULL AND manifest_path IS NOT NULL)
          THEN 'host:legacy'
          ELSE 'standalone'
       END
       WHERE owner IS NULL`,
   ],
};
