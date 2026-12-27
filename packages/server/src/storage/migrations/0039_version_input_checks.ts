// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/inputs.md, section 4: what a published version's last binding check
// found, kept per version so a load starts from it. `check_state` is JSON
// (service/inputs/check_state.ts): the check's findings, the inputs it
// refused and the extract findings by address. `content_hash` is the content
// the check was of, so a row is read only for that content. A new table,
// which the release before never reads.

import type { Migration } from "./migration";

export const versionInputChecks: Migration = {
   id: 39,
   name: "version_input_checks",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS version_input_checks (
         environment_id VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         version_id VARCHAR NOT NULL,
         content_hash VARCHAR,
         check_state VARCHAR NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_id, package_name, version_id)
      )
      `,
   ],
};
