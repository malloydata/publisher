// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.32.0 (#2890): from this release on a connection's secret is stored once
// and, with store.secretsKey set, encrypted, and its `config` is `{}`. 0.30.x
// and earlier do not read such a store as it is, so 0041, the first migration
// they do not know, is marked as one the release before it cannot read: they
// refuse the store with PUBLISHER_STORE_TOO_NEW and change nothing in it. The
// 0.31.x releases know 0041 and are not affected by its mark (0045 says which
// of them open the store).

import { tableExists } from "./introspect";
import type { Migration } from "./migration";

export const refuseBefore0310: Migration = {
   id: 46,
   name: "refuse_before_0310",
   compatibleWithPrior: true,
   statements: [
      "UPDATE schema_migrations SET compatible_with_prior = FALSE WHERE version = 41",
   ],
   // The empty store the declared shape is read from has no ledger.
   run: async (tx, applyStatements) => {
      if (await tableExists(tx, "schema_migrations")) await applyStatements();
   },
};
