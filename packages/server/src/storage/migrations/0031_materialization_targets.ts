// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/local-state.md, "What a run records as it builds": one row per table a
// run builds, keyed by the run, the source entity it builds and the table (a
// host may name two tables for one source entity), written as the
// build moves through its phases (planned, building, built, swapping, swapped,
// failed), each phase before the warehouse step it guards. `address` and
// `generation` name the build; `physical_name` is the table it writes and
// `staging_name` the name it builds under first; `statement_handles` says
// where its warehouse statements run, so a later boot can find one a dead
// process left running; `entry` is the manifest entry once swapped, and
// `delta_range` the range an incremental delta applies; `owes` names the
// tables the build left in the warehouse that a later repair or re-send
// must settle (a parked copy, a staging table no stamp proves is its own,
// a backup it could not put back). `environment_id`
// lets a run's rows go with its environment. A new table, which the release
// before never reads.

import type { Migration } from "./migration";

export const materializationTargets: Migration = {
   id: 31,
   name: "materialization_targets",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS materialization_targets (
         materialization_id VARCHAR NOT NULL,
         source_entity_id VARCHAR NOT NULL,
         environment_id VARCHAR NOT NULL,
         kind VARCHAR NOT NULL,
         address VARCHAR NOT NULL,
         generation BIGINT,
         physical_name VARCHAR NOT NULL,
         staging_name VARCHAR,
         phase VARCHAR NOT NULL,
         statement_handles JSON,
         entry JSON,
         delta_range JSON,
         owes JSON,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (materialization_id, source_entity_id, physical_name)
      )
      `,
      // Load-bearing: a run's rows go with its environment, which is not a
      // key prefix.
      "CREATE INDEX IF NOT EXISTS idx_materialization_targets_environment ON materialization_targets(environment_id)",
   ],
};
