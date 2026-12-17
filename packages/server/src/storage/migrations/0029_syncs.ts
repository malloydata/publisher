// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Keyed by environment id, not name, so a recreated environment never inherits the old one's secrets.
// A new table the release before never reads, so it carries `revision` from the start.

import type { Migration } from "./migration";

export const syncs: Migration = {
   id: 29,
   name: "syncs",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS syncs (
         environment_id VARCHAR NOT NULL,
         name VARCHAR NOT NULL,
         source VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         settings JSON NOT NULL,
         secrets JSON NOT NULL,
         created_at TIMESTAMP NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         revision BIGINT NOT NULL DEFAULT 1,
         PRIMARY KEY (environment_id, name)
      )
      `,
   ],
};
