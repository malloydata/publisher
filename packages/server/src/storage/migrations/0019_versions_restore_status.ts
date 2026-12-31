// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.18.9 (#2035): `versions.restore_status` is NULL, or 'hash_mismatch': the
// version's folder was missing and its location no longer hashes to it.
// Terminal until the version is placed again (#1414).

import type { Migration } from "./migration";

export const versionsRestoreStatus: Migration = {
   id: 19,
   name: "versions_restore_status",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS restore_status VARCHAR",
   ],
};
