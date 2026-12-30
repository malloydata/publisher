// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Keyed by environment id, not name, so a recreated environment never inherits the old one's secrets, which
// live in `secrets` under `credentials/<environment id>/<name>`, named by `secret_ref` as a connection's are.
// No foreign key to `environments`: the release before never reads this table, so it deletes an environment without its credentials (an FK would refuse), and the next open's sweep removes them (storage/secrets.ts).
// A new table the release before never reads, so it carries `revision` from the start.

import type { Migration } from "./migration";

export const credentials: Migration = {
   id: 48,
   name: "credentials",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS credentials (
         environment_id VARCHAR NOT NULL,
         name VARCHAR NOT NULL,
         settings JSON NOT NULL,
         secret_ref VARCHAR,
         created_at TIMESTAMP NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         revision BIGINT NOT NULL DEFAULT 1,
         PRIMARY KEY (environment_id, name)
      )
      `,
   ],
};
