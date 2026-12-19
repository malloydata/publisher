// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.13.0 (#1603): the opt-in local workload log, one access record per row.
// Retired in 0.18.8; 0018 drops it.

import type { Migration } from "./migration";

export const workloadLog: Migration = {
   id: 15,
   name: "workload_log",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS workload_log (
         recorded_at TIMESTAMP NOT NULL,
         environment VARCHAR NOT NULL,
         package VARCHAR NOT NULL,
         model_path VARCHAR,
         source VARCHAR,
         shape_key VARCHAR,
         served_from VARCHAR,
         outcome VARCHAR NOT NULL,
         duration_ms BIGINT NOT NULL,
         row_count BIGINT,
         scanned_bytes BIGINT,
         record JSON NOT NULL
      )
      `,
   ],
};
