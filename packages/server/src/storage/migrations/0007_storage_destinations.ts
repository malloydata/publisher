// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.236 (#950): storage destinations, the warehouses materialization builds
// write to and serve from. Separate from `connections` because the namespaces
// are independent; `UNIQUE (environment_id, name)` says nothing about a
// same-named connection.

import type { Migration } from "./migration";

export const storageDestinations: Migration = {
   id: 7,
   name: "storage_destinations",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS storage_destinations (
         id VARCHAR PRIMARY KEY,
         environment_id VARCHAR NOT NULL,
         name VARCHAR NOT NULL,
         type VARCHAR NOT NULL,
         config JSON NOT NULL,
         created_at TIMESTAMP NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         FOREIGN KEY (environment_id) REFERENCES environments(id),
         UNIQUE (environment_id, name)
      )
      `,
      "CREATE INDEX IF NOT EXISTS idx_storage_destinations_environment_id ON storage_destinations(environment_id)",
   ],
};
