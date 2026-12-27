// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a package list answers without loading anything (docs/api-overview.md,
// "Package lists"): where an unversioned package came from, and how the last
// compile of each version, and of each package with no version, ended. Every
// column is nullable: NULL is "no result yet". last_read_failure_at is set
// while the last compile could not read the database, beside the result of the
// last one that could.
//
// A package whose first publish failed gets no `packages` row, because the
// release before loads every such row at boot. Its failure is kept here
// instead. No foreign key to `environments`: that release deletes an
// environment without reading this table.

import type { Migration } from "./migration";

export const packageListColumns: Migration = {
   id: 38,
   name: "package_list_columns",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE packages ADD COLUMN IF NOT EXISTS location VARCHAR",
      "ALTER TABLE packages ADD COLUMN IF NOT EXISTS last_compile_result VARCHAR",
      "ALTER TABLE packages ADD COLUMN IF NOT EXISTS last_compile_at TIMESTAMP",
      "ALTER TABLE packages ADD COLUMN IF NOT EXISTS last_compile_error VARCHAR",
      "ALTER TABLE packages ADD COLUMN IF NOT EXISTS last_read_failure_at TIMESTAMP",
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS last_compile_result VARCHAR",
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS last_compile_at TIMESTAMP",
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS last_compile_error VARCHAR",
      "ALTER TABLE versions ADD COLUMN IF NOT EXISTS last_read_failure_at TIMESTAMP",
      `
      CREATE TABLE IF NOT EXISTS failed_first_publishes (
         environment_id VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         location VARCHAR,
         error VARCHAR,
         finished_at TIMESTAMP,
         last_read_failure_at TIMESTAMP,
         PRIMARY KEY (environment_id, package_name)
      )
      `,
   ],
};
