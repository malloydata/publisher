// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.196 (#503, #696): environments, their packages and their connections.
//
// Package-level state lives on `packages`; per-version state arrived with
// `versions` in 0013, and `packages.latest_version` with it.

import type { Migration } from "./migration";

export const environmentsPackagesConnections: Migration = {
   id: 2,
   name: "environments_packages_connections",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS environments (
         id VARCHAR PRIMARY KEY,
         name VARCHAR NOT NULL UNIQUE,
         path VARCHAR NOT NULL,
         description VARCHAR,
         metadata JSON,
         created_at TIMESTAMP NOT NULL,
         updated_at TIMESTAMP NOT NULL
      )
      `,
      `
      CREATE TABLE IF NOT EXISTS packages (
         id VARCHAR PRIMARY KEY,
         environment_id VARCHAR NOT NULL,
         name VARCHAR NOT NULL,
         description VARCHAR,
         manifest_path VARCHAR NOT NULL,
         metadata JSON,
         created_at TIMESTAMP NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         FOREIGN KEY (environment_id) REFERENCES environments(id),
         UNIQUE (environment_id, name)
      )
      `,
      `
      CREATE TABLE IF NOT EXISTS connections (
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
      "CREATE INDEX IF NOT EXISTS idx_packages_environment_id ON packages(environment_id)",
      "CREATE INDEX IF NOT EXISTS idx_connections_environment_id ON connections(environment_id)",
   ],
};
