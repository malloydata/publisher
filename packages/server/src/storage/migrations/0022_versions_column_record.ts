// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `versions.column_record` is NULL, or the JSON record of the Malloy type of
// each column the version's text reads, taken when it was published
// (docs/schema-drift.md, section 10): a later load refuses what reads a
// column whose type changed since. NULL on a version published before it,
// which no load compares.

import type { Migration } from "./migration";

export const versionsColumnRecord: Migration = {
   id: 22,
   name: "versions_column_record",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS column_record VARCHAR",
   ],
};
