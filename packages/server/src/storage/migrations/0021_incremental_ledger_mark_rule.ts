// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `incremental_ledger.mark_rule`: which rule placed a recorded boundary
// (`zoned_clock`, `zoneless_clock_minus_12h`, `newest_value`). Nullable: a
// boundary recorded before this migration names none and reads as
// `unknown`, as does a row the release before inserts while rolled back. A
// row that release updates keeps the mark_rule this release wrote, which may
// no longer describe its new boundary, until this release records the next
// mark.

import type { Migration } from "./migration";

export const incrementalLedgerMarkRule: Migration = {
   id: 21,
   name: "incremental_ledger_mark_rule",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE incremental_ledger ADD COLUMN IF NOT EXISTS mark_rule VARCHAR",
   ],
};
