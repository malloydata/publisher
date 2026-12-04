// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.15.0 (#1864): `versions.host_owned` says a host has bound the version (a
// manifest it named bound) or built it (its instructed run committed): from
// then on its binding is the host's, so a clear serves live and a load with no
// manifest serves live, never this server's own run store.
//
// Rows written before the column existed are filled once: host-owned when the
// row names a manifest, or when an orchestrated run built that version.

import type { Migration } from "./migration";

export const versionsHostOwned: Migration = {
   id: 16,
   name: "versions_host_owned",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS host_owned BOOLEAN",
      `UPDATE versions SET host_owned = (
         manifest_path IS NOT NULL OR EXISTS (
            SELECT 1 FROM materializations m
            WHERE m.environment_id = versions.environment_id
              AND m.package_name = versions.package_name
              AND m.version = versions.version_id
              AND coalesce(json_extract_string(m.metadata, '$.mode'), '') = 'orchestrated'
         )
      ) WHERE host_owned IS NULL`,
   ],
};
