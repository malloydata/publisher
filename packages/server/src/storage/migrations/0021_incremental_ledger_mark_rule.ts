// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `incremental_ledger.mark_rule`: which rule placed a recorded boundary
// (`zoned_clock`, `zoneless_clock_minus_12h`, `newest_value`). Nullable: a
// boundary an earlier release recorded, and one the release before writes
// while rolled back, names none and reads as `unknown`.

import type { Migration } from "./migration";

export const incrementalLedgerMarkRule: Migration = {
   id: 21,
   name: "incremental_ledger_mark_rule",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE incremental_ledger ADD COLUMN IF NOT EXISTS mark_rule VARCHAR",
   ],
};
