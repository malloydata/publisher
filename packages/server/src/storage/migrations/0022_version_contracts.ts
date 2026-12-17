// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/inputs.md, section 2: a published version's input contract, kept per
// version by a server with no host. `contract` is the machine form (JSON) and
// `contracts_malloy` the generated `contracts.malloy`, both as the load that
// captured them returned them; `content_hash` is the version's content hash
// when it was captured, so a contract is read only for the content it was
// captured from. `contract_location` is where a host keeps the version's
// contract, named on a placement, bind or reload: a load reads it from there
// in place of a contract of its own. A new table, which the release before
// never reads.

import type { Migration } from "./migration";

export const versionContracts: Migration = {
   id: 22,
   name: "version_contracts",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS version_contracts (
         environment_id VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         version_id VARCHAR NOT NULL,
         content_hash VARCHAR,
         contract VARCHAR,
         contracts_malloy VARCHAR,
         captured_at TIMESTAMP,
         contract_location VARCHAR,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_id, package_name, version_id)
      )
      `,
   ],
};
