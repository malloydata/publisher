// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/ingest-design.md, section 3: which package's pipelines own a schema of
// a lake catalog, one row per schema whatever the environment, so two packages
// never land in one, nor two environments. `catalog` is a hash of the catalog's
// identity (SchemaClaimRepository), never a connection's name. The key is the
// lock two claims meet on. A new table, which the release before never reads.
// No foreign key to `environments`: that release deletes an environment without
// its rows here, which a key would refuse. A row left behind is free to the
// next claim: no later environment has its id.

import type { Migration } from "./migration";

export const schemaClaims: Migration = {
   id: 47,
   name: "schema_claims",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS schema_claims (
         catalog VARCHAR NOT NULL,
         schema_name VARCHAR NOT NULL,
         environment_id VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         PRIMARY KEY (catalog, schema_name)
      )
      `,
   ],
};
