// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.18.8 (#2102): the workload log store was retired. Nothing writes or reads
// `workload_log`, and the pruning that held it to a retention window went with
// it, so it is dropped rather than kept forever.

import type { Migration } from "./migration";

export const dropWorkloadLog: Migration = {
   id: 18,
   name: "drop_workload_log",
   compatibleWithPrior: true,
   // Recorded, not run, on Postgres: no release wrote a workload log there,
   // so a workload_log in its schema is another application's.
   embeddedOnly: true,
   statements: ["DROP TABLE IF EXISTS workload_log"],
};
