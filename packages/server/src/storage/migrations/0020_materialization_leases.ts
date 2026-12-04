// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// #2213: a run's lease: `materializations.lease_owner` (`<hostname>:<pid>:<bootId>`)
// and `lease_expires_at`, renewed by its process's heartbeat. A run whose lease
// has expired is failed by a sweep, without a restart. Both nullable: the
// release before reads and writes the table without them, and a run it writes
// (no lease) is handled as before.

import type { Migration } from "./migration";

export const materializationLeases: Migration = {
   id: 20,
   name: "materialization_leases",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE materializations ADD COLUMN IF NOT EXISTS lease_owner VARCHAR",
      "ALTER TABLE materializations ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMP",
   ],
};
