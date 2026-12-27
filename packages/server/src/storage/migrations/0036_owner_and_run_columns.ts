// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.29.0 (#2852, the expand half): the readers move to `versions.owner` and to
// the run control columns `materializations.trigger`, `mode` and `scope`
// (0027), and stop reading `versions.host_owned` and those `metadata` copies
// (`version`, 0013, has been the one read of `metadata.versionId` since it
// was added, and every release writes both, so it needs nothing here).
// Every release from 0.27.0 writes `owner` beside `host_owned`, and every
// release from 0.26.2 writes the run columns beside the metadata, so a row a
// 0.28.x rollback writes already holds both. What can still disagree is a row
// a release before those wrote after a rollback, which 0027 and 0029 did not
// reach: this settles it once, as the readers of 0.28.x read it, before the
// copies stop being read.
//
// - A version marked `host_owned`, or with no owner and a manifest (0016's
//   reading of a NULL mark), is `host:legacy` unless it names a host already;
//   any other version with no owner is `standalone`.
// - A run's NULL control column takes the metadata's value.
//
// Nothing is dropped and both copies are still written, so 0.28.x opens the
// store and reads it as before.

import type { Migration } from "./migration";

export const ownerAndRunColumns: Migration = {
   id: 36,
   name: "owner_and_run_columns",
   compatibleWithPrior: true,
   statements: [
      `UPDATE versions SET owner = 'host:legacy'
        WHERE (host_owned IS TRUE
               OR (host_owned IS NULL AND owner IS NULL AND manifest_path IS NOT NULL))
          AND (owner IS NULL OR owner NOT LIKE 'host:%')`,
      "UPDATE versions SET owner = 'standalone' WHERE owner IS NULL",
      `UPDATE materializations
          SET trigger = coalesce(trigger, metadata->>'trigger'),
              mode = coalesce(mode, metadata->>'mode'),
              scope = coalesce(scope, metadata->>'scope')
        WHERE (trigger IS NULL AND (metadata->>'trigger') IS NOT NULL)
           OR (mode IS NULL AND (metadata->>'mode') IS NOT NULL)
           OR (scope IS NULL AND (metadata->>'scope') IS NOT NULL)`,
   ],
};
