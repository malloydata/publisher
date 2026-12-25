// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/materialization.md, "Telling a slow build from a stuck one": when each
// of a run's targets first entered `building`, written once and never
// overwritten, so a reader can say how long a build has run beside its
// `updated_at`, which the run's lease renewal now advances. A nullable column
// the release before never reads: it writes its targets with the column NULL,
// and a target with none reports no start.

import type { Migration } from "./migration";

export const materializationTargetStartedAt: Migration = {
   id: 40,
   name: "materialization_target_started_at",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE materialization_targets ADD COLUMN IF NOT EXISTS started_at TIMESTAMP",
   ],
};
