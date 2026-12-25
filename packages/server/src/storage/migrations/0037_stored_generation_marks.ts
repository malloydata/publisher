// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/design/stored-generations.md, W5: the highest generation any
// run of a package recorded writing at each address, raised in the same
// transaction as the run record that names it (its write records or its
// manifest). A standalone run mints past it as well as past its run history,
// so a run record deleted (a run DELETE, a version archive, a package
// delete) never takes the number with it: the table it wrote may still carry
// that build's stamp. Only an environment delete removes a row. A new table,
// which the release before never reads: rolled back to it, the minter reads
// the run history alone, as before.

import type { Migration } from "./migration";

export const storedGenerationMarks: Migration = {
   id: 37,
   name: "stored_generation_marks",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS stored_generation_marks (
         environment_id VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         address VARCHAR NOT NULL,
         generation BIGINT NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_id, package_name, address)
      )
      `,
   ],
};
