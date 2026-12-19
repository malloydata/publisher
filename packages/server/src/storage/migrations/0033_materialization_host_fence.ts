// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The host's fence (docs/design/server-domain.md §1.6): the epoch a
// fenced run carried, as a column, so a create can refuse an epoch older than
// the newest this server recorded for the package. NULL on an unfenced run
// and on every run written before it. The run's metadata echoes it too
// (`metadata.fence`). A new nullable column the release before never names,
// so that release still reads and writes the store.

import type { Migration } from "./migration";

export const materializationHostFence: Migration = {
   id: 33,
   name: "materialization_host_fence",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE materializations ADD COLUMN IF NOT EXISTS host_fence BIGINT",
   ],
};
