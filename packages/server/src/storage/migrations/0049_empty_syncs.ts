// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// No sync is declared any more, so every environment's rows go, with the
// secrets they owned. The table stays: the release before declares it, and a
// row of an environment that does not exist is a downgrade mark, kept here.

import type { Migration } from "./migration";

export const emptySyncs: Migration = {
   id: 49,
   name: "empty_syncs",
   compatibleWithPrior: true,
   // Each DELETE is issued by `run`, on the migration's transaction.
   statements: [],
   run: async (tx) => {
      await tx.run("DELETE FROM secrets WHERE left(ref, 6) = 'syncs/'");
      await tx.run(
         "DELETE FROM syncs WHERE environment_id IN (SELECT id FROM environments)",
      );
   },
};
