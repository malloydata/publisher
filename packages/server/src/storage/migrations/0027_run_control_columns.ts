// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, step 3: a run's control fields promoted to columns
// (the plan's materialization_runs: trigger, mode, scope). Backfilled from the
// run's metadata, which a run still carries for the release before: that
// release writes runs with these columns NULL, and the reads fall back to the
// metadata for them.

import type { Migration } from "./migration";

export const runControlColumns: Migration = {
   id: 27,
   name: "run_control_columns",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE materializations ADD COLUMN IF NOT EXISTS trigger VARCHAR",
      "ALTER TABLE materializations ADD COLUMN IF NOT EXISTS mode VARCHAR",
      "ALTER TABLE materializations ADD COLUMN IF NOT EXISTS scope VARCHAR",
      `UPDATE materializations
          SET trigger = (metadata->>'trigger'),
              mode = (metadata->>'mode'),
              scope = (metadata->>'scope')
        WHERE metadata IS NOT NULL
          AND trigger IS NULL AND mode IS NULL AND scope IS NULL`,
   ],
};
