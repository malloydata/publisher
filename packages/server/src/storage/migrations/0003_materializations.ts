// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.196 (#666, #696): materialization runs.
//
// `active_key` enforces at most one active (non-terminal) run per
// (environment, package): it is `{environment_id}|{package_name}` while active
// and NULL once terminal, and its unique index makes a concurrent second
// create fail with a constraint violation (translated to
// `MaterializationConflictError`) instead of racing.

import type { Migration } from "./migration";

export const materializations: Migration = {
   id: 3,
   name: "materializations",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS materializations (
         id VARCHAR PRIMARY KEY,
         environment_id VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         status VARCHAR NOT NULL,
         active_key VARCHAR,
         started_at TIMESTAMP,
         completed_at TIMESTAMP,
         error TEXT,
         metadata JSON,
         created_at TIMESTAMP NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         FOREIGN KEY (environment_id) REFERENCES environments(id)
      )
      `,
      "CREATE INDEX IF NOT EXISTS idx_materializations_environment_package ON materializations(environment_id, package_name)",
      "CREATE UNIQUE INDEX IF NOT EXISTS idx_materializations_active_key ON materializations(active_key)",
   ],
};
